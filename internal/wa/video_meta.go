package wa

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

const (
	videoMetaTimeout   = 10 * time.Second
	videoThumbMaxBytes = 24 << 10 // 24 KiB WhatsApp video JPEGThumbnail budget
	videoThumbMaxRead  = 1 << 20  // 1 MiB ceiling reading single frame from ffmpeg stdout
)

type ffprobeOutput struct {
	Streams []struct {
		Width    int    `json:"width"`
		Height   int    `json:"height"`
		Duration string `json:"duration"`
	} `json:"streams"`
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
}

func extractVideoMessage(msg *waE2E.Message) *waE2E.VideoMessage {
	if msg == nil {
		return nil
	}
	if vm := msg.GetVideoMessage(); vm != nil {
		return vm
	}
	return msg.GetViewOnceMessageV2().GetMessage().GetVideoMessage()
}

// applyVideoMetadata probes filePath with ffprobe/ffmpeg (when installed; silent no-op if absent)
// to populate Width, Height, Seconds, and a first-frame scaled JPEGThumbnail (<= 24 KiB) on vidMsg.
func applyVideoMetadata(ctx context.Context, filePath string, vidMsg *waE2E.VideoMessage) {
	if vidMsg == nil || strings.TrimSpace(filePath) == "" {
		return
	}
	if ffprobePath, err := exec.LookPath("ffprobe"); err == nil {
		pCtx, cancel := context.WithTimeout(ctx, videoMetaTimeout)
		cmd := exec.CommandContext(pCtx, ffprobePath,
			"-v", "error",
			"-select_streams", "v:0",
			"-show_entries", "stream=width,height,duration:format=duration",
			"-of", "json",
			filePath,
		)
		out, runErr := cmd.Output()
		cancel()
		if runErr == nil && len(out) > 0 {
			var probe ffprobeOutput
			if json.Unmarshal(out, &probe) == nil {
				var durStr string
				if len(probe.Streams) > 0 {
					s := probe.Streams[0]
					if s.Width > 0 {
						vidMsg.Width = proto.Uint32(uint32(s.Width))
					}
					if s.Height > 0 {
						vidMsg.Height = proto.Uint32(uint32(s.Height))
					}
					durStr = strings.TrimSpace(s.Duration)
				}
				if durStr == "" || strings.EqualFold(durStr, "N/A") {
					durStr = strings.TrimSpace(probe.Format.Duration)
				}
				if durStr != "" && !strings.EqualFold(durStr, "N/A") {
					if secF, pErr := strconv.ParseFloat(durStr, 64); pErr == nil && secF > 0 && !math.IsNaN(secF) && !math.IsInf(secF, 0) {
						secs := uint64(math.Round(secF))
						if secs == 0 {
							secs = 1
						}
						if secs > math.MaxUint32 {
							secs = math.MaxUint32
						}
						vidMsg.Seconds = proto.Uint32(uint32(secs))
					}
				}
			}
		}
	}

	if ffmpegPath, err := exec.LookPath("ffmpeg"); err == nil {
		tCtx, cancel := context.WithTimeout(ctx, videoMetaTimeout)
		cmd := exec.CommandContext(tCtx, ffmpegPath,
			"-v", "error",
			"-i", filePath,
			"-frames:v", "1",
			"-vf", "scale='min(320,iw)':'min(320,ih)':force_original_aspect_ratio=decrease",
			"-f", "image2pipe",
			"-vcodec", "mjpeg",
			"-q:v", "6",
			"pipe:1",
		)
		stdout, pErr := cmd.StdoutPipe()
		if pErr == nil && cmd.Start() == nil {
			rawFrame, _ := io.ReadAll(io.LimitReader(stdout, videoThumbMaxRead))
			_ = stdout.Close()
			cancel()
			_ = cmd.Wait()
			if len(rawFrame) > 0 {
				thumb := rawFrame
				if len(thumb) > videoThumbMaxBytes {
					if shrunk := encodeInlineImagePreview(rawFrame, videoThumbMaxBytes); len(shrunk) > 0 {
						thumb = shrunk
					}
				}
				if len(thumb) > 0 && len(thumb) <= videoThumbMaxBytes {
					vidMsg.JPEGThumbnail = thumb
				}
			}
		} else {
			cancel()
		}
	}
}

// convertGifToMP4IfAvailable converts a looping .gif to an H.264/yuv420p MP4 via ffmpeg
// so WhatsApp renders it smoothly with GifPlayback=true. Falls back silently if ffmpeg is absent.
func convertGifToMP4IfAvailable(ctx context.Context, srcPath string) (mp4Bytes []byte, mp4Path string, cleanup func()) {
	noop := func() {}
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil, "", noop
	}
	tmpFile, err := os.CreateTemp("", "wac-gif-*.mp4")
	if err != nil {
		return nil, "", noop
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	cleanupFn := func() { _ = os.Remove(tmpPath) }

	tCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tCtx, ffmpegPath,
		"-y", "-v", "error",
		"-i", srcPath,
		"-movflags", "faststart",
		"-pix_fmt", "yuv420p",
		"-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",
		"-an",
		tmpPath,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		cleanupFn()
		return nil, "", noop
	}
	raw, err := readFileLimited(tmpPath, maxUploadBytes)
	if err != nil || len(raw) == 0 {
		cleanupFn()
		return nil, "", noop
	}
	return raw, tmpPath, cleanupFn
}
