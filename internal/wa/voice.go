package wa

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

const (
	voiceNoteWaveformBars = 64
	voiceTranscodeTimeout = 60 * time.Second
	maxWaveformPCMBytes   = 32 << 20 // 32 MiB (~33 minutes @ 8kHz mono s16le)
)

// isOggOpus reports whether data begins with an Ogg page carrying an OpusHead packet (RFC 7845).
func isOggOpus(data []byte) bool {
	if len(data) < 36 || !bytes.Equal(data[:4], []byte("OggS")) {
		return false
	}
	segCount := int(data[26])
	payloadStart := 27 + segCount
	if payloadStart+8 > len(data) {
		return false
	}
	return bytes.Equal(data[payloadStart:payloadStart+8], []byte("OpusHead"))
}

// parseOggOpusDuration scans Ogg pages in pure Go to extract the Opus duration in seconds
// (48 kHz granule clock minus OpusHead pre-skip) and audio page payload sizes.
func parseOggOpusDuration(data []byte) (seconds uint32, pageSizes []int) {
	var preSkip uint16
	var maxGranule uint64
	pageIdx := 0

	for off := 0; off+27 <= len(data); {
		if !bytes.Equal(data[off:off+4], []byte("OggS")) {
			next := bytes.Index(data[off+1:], []byte("OggS"))
			if next < 0 {
				break
			}
			off += 1 + next
			continue
		}
		granule := binary.LittleEndian.Uint64(data[off+6 : off+14])
		segCount := int(data[off+26])
		hdrEnd := off + 27 + segCount
		if hdrEnd > len(data) {
			break
		}
		payloadLen := 0
		for i := 0; i < segCount; i++ {
			payloadLen += int(data[off+27+i])
		}
		pageEnd := hdrEnd + payloadLen
		if pageEnd > len(data) {
			break
		}
		payload := data[hdrEnd:pageEnd]
		if pageIdx == 0 && len(payload) >= 12 && bytes.Equal(payload[:8], []byte("OpusHead")) {
			preSkip = binary.LittleEndian.Uint16(payload[10:12])
		} else if pageIdx >= 2 && payloadLen > 0 {
			pageSizes = append(pageSizes, payloadLen)
		}
		if granule != ^uint64(0) && granule > maxGranule {
			maxGranule = granule
		}
		pageIdx++
		off = pageEnd
	}

	if maxGranule > uint64(preSkip) {
		samples := maxGranule - uint64(preSkip)
		secs := (samples + 24000) / 48000
		if secs == 0 {
			secs = 1
		}
		if secs > math.MaxUint32 {
			secs = math.MaxUint32
		}
		seconds = uint32(secs)
	}
	return seconds, pageSizes
}

// computeWaveformFromPCM16 computes WhatsApp's 64-bar PTT waveform (each byte 0..100)
// from signed 16-bit little-endian mono PCM audio.
func computeWaveformFromPCM16(pcm []byte) []byte {
	nSamples := len(pcm) / 2
	out := make([]byte, voiceNoteWaveformBars)
	if nSamples == 0 {
		return out
	}
	rms := make([]float64, voiceNoteWaveformBars)
	var peak float64
	for bar := 0; bar < voiceNoteWaveformBars; bar++ {
		start := bar * nSamples / voiceNoteWaveformBars
		end := (bar + 1) * nSamples / voiceNoteWaveformBars
		if end <= start {
			end = start + 1
		}
		if end > nSamples {
			end = nSamples
		}
		var sumSq float64
		count := 0
		for i := start; i < end; i++ {
			s := int16(binary.LittleEndian.Uint16(pcm[i*2 : i*2+2]))
			f := float64(s) / 32768.0
			sumSq += f * f
			count++
		}
		if count > 0 {
			v := math.Sqrt(sumSq / float64(count))
			rms[bar] = v
			if v > peak {
				peak = v
			}
		}
	}
	if peak <= 0 {
		return out
	}
	for bar, v := range rms {
		if v <= 0 {
			continue
		}
		// Mild sqrt curve matches WhatsApp mobile visual loudness scaling.
		norm := math.Sqrt(v / peak)
		val := int(math.Round(norm * 100))
		if val < 5 {
			val = 5
		}
		if val > 100 {
			val = 100
		}
		out[bar] = byte(val)
	}
	return out
}

// computeFallbackWaveform generates a clean 64-byte waveform from Ogg Opus page sizes
// when ffmpeg is unavailable to decode raw PCM.
func computeFallbackWaveform(pageSizes []int) []byte {
	out := make([]byte, voiceNoteWaveformBars)
	if len(pageSizes) == 0 {
		for i := range out {
			out[i] = 35
		}
		return out
	}
	maxSz := 0
	for _, sz := range pageSizes {
		if sz > maxSz {
			maxSz = sz
		}
	}
	if maxSz <= 0 {
		maxSz = 1
	}
	for i := 0; i < voiceNoteWaveformBars; i++ {
		idx := i * len(pageSizes) / voiceNoteWaveformBars
		if idx >= len(pageSizes) {
			idx = len(pageSizes) - 1
		}
		val := 15 + (pageSizes[idx]*70)/maxSz
		if val > 95 {
			val = 95
		}
		out[i] = byte(val)
	}
	return out
}

// prepareVoiceNoteAudio guarantees WhatsApp PTT voice notes are valid OGG Opus (converting
// MP3/WAV/M4A/AAC via ffmpeg when installed, or returning a clear actionable error when
// ffmpeg is missing) and extracts real duration (Seconds) and 64-bar Waveform.
func prepareVoiceNoteAudio(ctx context.Context, srcPath string, data []byte, mimeType, ext string) (outData []byte, outMime string, converted bool, seconds uint32, waveform []byte, err error) {
	return prepareVoiceNoteAudioWithLookPath(ctx, srcPath, data, mimeType, ext, exec.LookPath)
}

func prepareVoiceNoteAudioWithLookPath(
	ctx context.Context,
	srcPath string,
	data []byte,
	mimeType, ext string,
	lookPath func(string) (string, error),
) (outData []byte, outMime string, converted bool, seconds uint32, waveform []byte, err error) {
	outData = data
	outMime = "audio/ogg; codecs=opus"
	audioFileForWaveform := srcPath

	ffmpegPath, ffErr := lookPath("ffmpeg")

	if !isOggOpus(data) {
		if ffErr != nil {
			got := ext
			if got == "" {
				got = mimeType
			}
			return nil, "", false, 0, nil, fmt.Errorf(
				"voice_note requires OGG Opus audio (got %s); install ffmpeg for automatic conversion (macOS: brew install ffmpeg, Windows: winget install Gyan.FFmpeg, Linux: apt install ffmpeg), pass an .ogg/.opus file, or use media_type=\"audio\"",
				got,
			)
		}
		tmpFile, tErr := os.CreateTemp("", "wac-ptt-*.ogg")
		if tErr != nil {
			return nil, "", false, 0, nil, fmt.Errorf("create temp voice note: %w", tErr)
		}
		tmpPath := tmpFile.Name()
		_ = tmpFile.Close()
		defer func() { _ = os.Remove(tmpPath) }()

		tCtx, cancel := context.WithTimeout(ctx, voiceTranscodeTimeout)
		cmd := exec.CommandContext(tCtx, ffmpegPath,
			"-y", "-v", "error",
			"-i", srcPath,
			"-vn", "-ac", "1", "-ar", "48000",
			"-c:a", "libopus", "-b:a", "32k", "-application", "voip",
			"-f", "ogg", tmpPath,
		)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		cancel()
		if runErr != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return nil, "", false, 0, nil, fmt.Errorf("ffmpeg voice_note conversion to OGG Opus failed: %s (%w)", msg, runErr)
			}
			return nil, "", false, 0, nil, fmt.Errorf("ffmpeg voice_note conversion to OGG Opus failed: %w", runErr)
		}
		raw, rErr := readFileLimited(tmpPath, maxUploadBytes)
		if rErr != nil {
			return nil, "", false, 0, nil, fmt.Errorf("read converted voice note: %w", rErr)
		}
		if !isOggOpus(raw) {
			return nil, "", false, 0, nil, fmt.Errorf("ffmpeg produced non-Opus output for voice_note")
		}
		outData = raw
		converted = true
		audioFileForWaveform = tmpPath
	}

	seconds, pageSizes := parseOggOpusDuration(outData)
	if ffErr == nil && audioFileForWaveform != "" {
		if pcm, pErr := decodePCM16ForWaveform(ctx, ffmpegPath, audioFileForWaveform); pErr == nil && len(pcm) >= 2 {
			waveform = computeWaveformFromPCM16(pcm)
		}
	}
	if len(waveform) != voiceNoteWaveformBars {
		waveform = computeFallbackWaveform(pageSizes)
	}
	return outData, outMime, converted, seconds, waveform, nil
}

func readFileLimited(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("converted file exceeds %d MiB limit", maxBytes>>20)
	}
	return data, nil
}

func decodePCM16ForWaveform(ctx context.Context, ffmpegPath, audioPath string) ([]byte, error) {
	tCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tCtx, ffmpegPath,
		"-v", "error",
		"-i", audioPath,
		"-t", "2000",
		"-vn", "-ac", "1", "-ar", "8000",
		"-f", "s16le", "pipe:1",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	pcm, readErr := io.ReadAll(io.LimitReader(stdout, maxWaveformPCMBytes))
	_ = stdout.Close()
	cancel()
	waitErr := cmd.Wait()
	if readErr != nil {
		return nil, readErr
	}
	if waitErr != nil && len(pcm) == 0 {
		return nil, waitErr
	}
	return pcm, nil
}

func replaceExtWithOgg(fileName string) string {
	ext := filepath.Ext(fileName)
	if ext == "" {
		return fileName + ".ogg"
	}
	return strings.TrimSuffix(fileName, ext) + ".ogg"
}

func applyAudioMetadata(msg *waE2E.Message, seconds uint32, waveform []byte) {
	if msg == nil || (seconds == 0 && len(waveform) == 0) {
		return
	}
	am := msg.GetAudioMessage()
	if am == nil {
		am = msg.GetViewOnceMessageV2Extension().GetMessage().GetAudioMessage()
	}
	if am == nil {
		return
	}
	if seconds > 0 {
		am.Seconds = proto.Uint32(seconds)
	}
	if len(waveform) > 0 {
		am.Waveform = waveform
	}
}
