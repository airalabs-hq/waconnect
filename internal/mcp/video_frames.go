package mcp

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	maxVideoKeyframes    = 4
	maxVideoFrameBytes   = 384 << 10 // 384 KiB per inline keyframe
	videoExtractTimeout  = 25 * time.Second
)

// extractVideoKeyframes extracts up to maxFrames evenly-spaced JPEG frames (max 640px wide)
// from a local video file using ffmpeg so vision-capable MCP clients can inspect video messages.
// Returns (nil, nil) gracefully when ffmpeg is not installed.
func extractVideoKeyframes(ctx context.Context, videoPath string, maxFrames int) ([][]byte, error) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil, nil
	}
	if maxFrames <= 0 || maxFrames > maxVideoKeyframes {
		maxFrames = maxVideoKeyframes
	}
	tmpDir, err := os.MkdirTemp("", "wac-vframes-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	fpsExpr := "1"
	if dur := probeVideoDurationSeconds(ctx, videoPath); dur > float64(maxFrames) {
		fps := float64(maxFrames) / dur
		if fps < 0.05 {
			fps = 0.05
		}
		fpsExpr = fmt.Sprintf("%.4f", fps)
	}

	tCtx, cancel := context.WithTimeout(ctx, videoExtractTimeout)
	defer cancel()

	outPattern := filepath.Join(tmpDir, "frame_%02d.jpg")
	vf := fmt.Sprintf("fps=%s,scale=min(640\\,iw):-2", fpsExpr)
	cmd := exec.CommandContext(tCtx, ffmpegPath,
		"-v", "error",
		"-i", videoPath,
		"-vf", vf,
		"-frames:v", strconv.Itoa(maxFrames),
		"-q:v", "5",
		outPattern,
	)
	if err := cmd.Run(); err != nil {
		// Fallback for very short (<1s) clips where fps filter drops frames: grab first frame.
		fallbackCmd := exec.CommandContext(tCtx, ffmpegPath,
			"-v", "error",
			"-i", videoPath,
			"-vf", "scale=min(640\\,iw):-2",
			"-frames:v", "1",
			"-q:v", "5",
			filepath.Join(tmpDir, "frame_01.jpg"),
		)
		if err2 := fallbackCmd.Run(); err2 != nil {
			return nil, err
		}
	}

	matches, err := filepath.Glob(filepath.Join(tmpDir, "frame_*.jpg"))
	if err != nil || len(matches) == 0 {
		return nil, nil
	}
	sort.Strings(matches)
	frames := make([][]byte, 0, min(len(matches), maxFrames))
	for _, p := range matches {
		if len(frames) >= maxFrames {
			break
		}
		raw, rErr := os.ReadFile(p)
		if rErr == nil && len(raw) > 0 && len(raw) <= maxVideoFrameBytes {
			frames = append(frames, raw)
		}
	}
	return frames, nil
}

func probeVideoDurationSeconds(ctx context.Context, videoPath string) float64 {
	ffprobePath, err := exec.LookPath("ffprobe")
	if err != nil {
		return 0
	}
	tCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tCtx, ffprobePath,
		"-v", "error",
		"-show_entries", "format=duration",
		"-of", "default=noprint_wrappers=1:nokey=1",
		videoPath,
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return 0
	}
	secs, err := strconv.ParseFloat(strings.TrimSpace(out.String()), 64)
	if err != nil || secs <= 0 {
		return 0
	}
	return secs
}

// extractVideoAudioWAV extracts a video's audio track to a temporary 16 kHz mono WAV file
// for local Whisper transcription. Caller is responsible for removing the returned file.
func extractVideoAudioWAV(ctx context.Context, videoPath string) (string, error) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return "", fmt.Errorf("ffmpeg is required to extract audio from video for transcription")
	}
	tf, err := os.CreateTemp("", "wac-vaudio-*.wav")
	if err != nil {
		return "", err
	}
	outPath := tf.Name()
	_ = tf.Close()

	tCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(tCtx, ffmpegPath,
		"-y", "-v", "error",
		"-i", videoPath,
		"-vn", "-ac", "1", "-ar", "16000",
		"-f", "wav", outPath,
	)
	if err := cmd.Run(); err != nil {
		_ = os.Remove(outPath)
		return "", fmt.Errorf("failed to extract audio track from video: %w", err)
	}
	return outPath, nil
}
