package wa

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"testing"

	"go.mau.fi/whatsmeow"
)

func TestExtractImageThumbnailAndDims(t *testing.T) {
	// Generate an 800x400 synthetic PNG image.
	src := image.NewRGBA(image.Rect(0, 0, 800, 400))
	for y := 0; y < 400; y++ {
		for x := 0; x < 800; x++ {
			src.SetRGBA(x, y, color.RGBA{R: uint8(x % 256), G: uint8(y % 256), B: 128, A: 255})
		}
	}
	var raw bytes.Buffer
	if err := png.Encode(&raw, src); err != nil {
		t.Fatalf("encode png: %v", err)
	}

	w, h, thumb := extractImageThumbnailAndDims(raw.Bytes())
	if w != 800 || h != 400 {
		t.Fatalf("expected 800x400, got %dx%d", w, h)
	}
	if len(thumb) < 100 || len(thumb) > imageThumbMaxBytes {
		t.Fatalf("unexpected thumbnail size: %d bytes", len(thumb))
	}
	if thumb[0] != 0xff || thumb[1] != 0xd8 {
		t.Fatalf("expected valid JPEG magic header on thumbnail")
	}

	// Verify dimensions of the downscaled thumbnail itself (320x160).
	tImg, _, err := image.Decode(bytes.NewReader(thumb))
	if err != nil {
		t.Fatalf("decode thumbnail: %v", err)
	}
	if tImg.Bounds().Dx() != 320 || tImg.Bounds().Dy() != 160 {
		t.Fatalf("expected 320x160 thumbnail, got %dx%d", tImg.Bounds().Dx(), tImg.Bounds().Dy())
	}

	// Verify applyImageMetadata attaches to both normal and view-once ImageMessage.
	up := whatsmeow.UploadResponse{URL: "https://example.com/i", DirectPath: "/i", FileLength: uint64(raw.Len())}
	normal := buildMediaE2EMessage("image", "image/png", "photo.png", "hi", up, nil, false)
	applyImageMetadata(normal, w, h, thumb)
	if normal.GetImageMessage().GetWidth() != 800 || normal.GetImageMessage().GetHeight() != 400 || len(normal.GetImageMessage().GetJPEGThumbnail()) == 0 {
		t.Fatalf("missing image dims/thumb on normal ImageMessage")
	}
	vo := buildMediaE2EMessage("image", "image/png", "secret.png", "", up, nil, true)
	applyImageMetadata(vo, w, h, thumb)
	voIM := vo.GetViewOnceMessageV2().GetMessage().GetImageMessage()
	if voIM.GetWidth() != 800 || voIM.GetHeight() != 400 || len(voIM.GetJPEGThumbnail()) == 0 {
		t.Fatalf("missing image dims/thumb on view-once ImageMessage")
	}

	// Invalid bytes degrade gracefully without panic.
	bw, bh, bt := extractImageThumbnailAndDims([]byte("not-an-image"))
	if bw != 0 || bh != 0 || len(bt) != 0 {
		t.Fatalf("expected zero dims/thumb on invalid bytes, got %dx%d (%dB)", bw, bh, len(bt))
	}
}
