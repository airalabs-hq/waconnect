package wa

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"os"
	"strconv"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

const (
	imageThumbMaxDim          = 320
	imageThumbQuality         = 65
	imageThumbMaxBytes        = 32 << 10  // 32 KiB WhatsApp thumbnail budget
	inlinePreviewMaxDim       = 1024      // HD photo inline preview max edge
	inlinePreviewDefaultBytes = 250 << 10 // 250 KiB inline preview budget
)

func maxInlineDownloadBytesFromEnv() int64 {
	if raw := strings.TrimSpace(os.Getenv("WACONNECT_MAX_INLINE_MEDIA_KB")); raw != "" {
		if kb, err := strconv.Atoi(raw); err == nil && kb > 0 {
			return int64(kb) * 1024
		}
	}
	return maxInlineDownloadBytes
}

// generateInlineImagePreview decodes an on-disk HD photo and returns a downscaled JPEG
// preview (max 1024px edge, <= maxBytes) while keeping the full-resolution original intact on disk.
func generateInlineImagePreview(filePath string, maxBytes int) []byte {
	raw, err := readFileLimited(filePath, maxUploadBytes)
	if err != nil || len(raw) == 0 {
		return nil
	}
	return encodeInlineImagePreview(raw, maxBytes)
}

func encodeInlineImagePreview(data []byte, maxBytes int) []byte {
	if len(data) == 0 {
		return nil
	}
	if maxBytes <= 0 {
		maxBytes = inlinePreviewDefaultBytes
	}
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil
	}
	for _, maxDim := range []int{inlinePreviewMaxDim, 768, 512, 320} {
		resized := resizeImageMaxDim(img, maxDim)
		for _, q := range []int{82, 70, 58, 45, 32, 22} {
			var buf bytes.Buffer
			if encErr := jpeg.Encode(&buf, resized, &jpeg.Options{Quality: q}); encErr == nil {
				if buf.Len() <= maxBytes {
					return buf.Bytes()
				}
			}
		}
	}
	return nil
}

// extractImageThumbnailAndDims decodes JPEG/PNG/GIF bytes via Go stdlib to extract
// true pixel dimensions and a compact JPEG thumbnail so WhatsApp mobile/Web never
// render blank squares or distorted placeholders on sent photos.
func extractImageThumbnailAndDims(data []byte) (width, height uint32, thumb []byte) {
	if len(data) == 0 {
		return 0, 0, nil
	}
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return 0, 0, nil
	}
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return 0, 0, nil
	}
	width, height = uint32(w), uint32(h)

	thumbImg := resizeImageMaxDim(img, imageThumbMaxDim)
	for _, q := range []int{imageThumbQuality, 45, 30} {
		var buf bytes.Buffer
		if encErr := jpeg.Encode(&buf, thumbImg, &jpeg.Options{Quality: q}); encErr == nil {
			if buf.Len() <= imageThumbMaxBytes || q == 30 {
				thumb = buf.Bytes()
				break
			}
		}
	}
	return width, height, thumb
}

// resizeImageMaxDim downscales src proportionally so its longest edge is <= maxDim
// using a crisp pure-Go bilinear sampler (zero C/external dependencies).
func resizeImageMaxDim(src image.Image, maxDim int) image.Image {
	b := src.Bounds()
	sw, sh := b.Dx(), b.Dy()
	if sw <= 0 || sh <= 0 || (sw <= maxDim && sh <= maxDim) {
		return src
	}
	var dw, dh int
	if sw >= sh {
		dw = maxDim
		dh = (sh * maxDim) / sw
	} else {
		dh = maxDim
		dw = (sw * maxDim) / sh
	}
	if dw < 1 {
		dw = 1
	}
	if dh < 1 {
		dh = 1
	}
	dst := image.NewRGBA(image.Rect(0, 0, dw, dh))
	scaleX := float64(sw) / float64(dw)
	scaleY := float64(sh) / float64(dh)
	for y := 0; y < dh; y++ {
		sy := int(float64(y)*scaleY) + b.Min.Y
		if sy >= b.Max.Y {
			sy = b.Max.Y - 1
		}
		for x := 0; x < dw; x++ {
			sx := int(float64(x)*scaleX) + b.Min.X
			if sx >= b.Max.X {
				sx = b.Max.X - 1
			}
			r, g, bl, a := src.At(sx, sy).RGBA()
			dst.SetRGBA(x, y, color.RGBA{
				R: uint8(r >> 8),
				G: uint8(g >> 8),
				B: uint8(bl >> 8),
				A: uint8(a >> 8),
			})
		}
	}
	return dst
}

func applyImageMetadata(msg *waE2E.Message, width, height uint32, thumb []byte) {
	if msg == nil || (width == 0 && height == 0 && len(thumb) == 0) {
		return
	}
	im := msg.GetImageMessage()
	if im == nil {
		im = msg.GetViewOnceMessageV2().GetMessage().GetImageMessage()
	}
	if im == nil {
		return
	}
	if width > 0 {
		im.Width = proto.Uint32(width)
	}
	if height > 0 {
		im.Height = proto.Uint32(height)
	}
	if len(thumb) > 0 {
		im.JPEGThumbnail = thumb
	}
}
