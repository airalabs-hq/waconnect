package wa

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
)

// buildSyntheticOggPage constructs a structurally valid Ogg page header + payload for unit tests.
func buildSyntheticOggPage(granule uint64, payload []byte) []byte {
	var segs []byte
	rem := len(payload)
	for rem >= 255 {
		segs = append(segs, 255)
		rem -= 255
	}
	segs = append(segs, byte(rem))

	var buf bytes.Buffer
	buf.WriteString("OggS")
	buf.WriteByte(0) // version
	buf.WriteByte(0) // header type
	var g [8]byte
	binary.LittleEndian.PutUint64(g[:], granule)
	buf.Write(g[:])
	buf.Write(make([]byte, 12)) // serial, seq, crc
	buf.WriteByte(byte(len(segs)))
	buf.Write(segs)
	buf.Write(payload)
	return buf.Bytes()
}

func buildSyntheticOggOpus(durationSec uint64) []byte {
	opusHead := make([]byte, 19)
	copy(opusHead[:8], "OpusHead")
	opusHead[8] = 1
	opusHead[9] = 1
	binary.LittleEndian.PutUint16(opusHead[10:12], 312) // pre-skip
	binary.LittleEndian.PutUint32(opusHead[12:16], 48000)

	opusTags := append([]byte("OpusTags"), make([]byte, 16)...)

	var out bytes.Buffer
	out.Write(buildSyntheticOggPage(0, opusHead))
	out.Write(buildSyntheticOggPage(0, opusTags))
	out.Write(buildSyntheticOggPage(312+durationSec*48000/2, make([]byte, 120)))
	out.Write(buildSyntheticOggPage(312+durationSec*48000, make([]byte, 180)))
	return out.Bytes()
}

func TestOggOpusDetectionDurationAndWaveforms(t *testing.T) {
	ogg := buildSyntheticOggOpus(7)
	if !isOggOpus(ogg) {
		t.Fatal("expected synthetic Ogg Opus to be detected as Ogg Opus")
	}
	if isOggOpus([]byte("ID3\x03\x00fake mp3 bytes")) {
		t.Fatal("MP3 bytes must not be detected as Ogg Opus")
	}
	if isOggOpus(buildSyntheticOggPage(0, []byte("\x01vorbis"))) {
		t.Fatal("Ogg Vorbis must not be detected as Ogg Opus")
	}

	secs, sizes := parseOggOpusDuration(ogg)
	if secs != 7 {
		t.Fatalf("expected 7s duration from Ogg Opus granule, got %ds", secs)
	}
	if len(sizes) != 2 {
		t.Fatalf("expected 2 audio page sizes, got %v", sizes)
	}

	fb := computeFallbackWaveform(sizes)
	if len(fb) != voiceNoteWaveformBars {
		t.Fatalf("expected %d waveform bars, got %d", voiceNoteWaveformBars, len(fb))
	}
	for i, b := range fb {
		if b == 0 || b > 100 {
			t.Fatalf("bar %d out of range: %d", i, b)
		}
	}

	// Build 1s of 8kHz mono s16le sine wave and verify PCM waveform scaling.
	pcm := make([]byte, 8000*2)
	for i := 0; i < 8000; i++ {
		sample := int16(math.Sin(float64(i)*2*math.Pi*440/8000) * 20000)
		binary.LittleEndian.PutUint16(pcm[i*2:i*2+2], uint16(sample))
	}
	wf := computeWaveformFromPCM16(pcm)
	if len(wf) != voiceNoteWaveformBars {
		t.Fatalf("expected %d PCM waveform bars, got %d", voiceNoteWaveformBars, len(wf))
	}
	if wf[0] < 50 || wf[63] < 50 {
		t.Fatalf("expected strong non-zero waveform bars for sine wave, got first=%d last=%d", wf[0], wf[63])
	}

	// Verify applyAudioMetadata attaches Seconds & Waveform to both normal and view-once voice notes.
	up := whatsmeow.UploadResponse{URL: "https://example.com/v", DirectPath: "/v", FileLength: uint64(len(ogg))}
	normal := buildMediaE2EMessage("voice_note", "audio/ogg; codecs=opus", "n.ogg", "", up, nil, false)
	applyAudioMetadata(normal, secs, wf)
	if normal.GetAudioMessage().GetSeconds() != 7 || len(normal.GetAudioMessage().GetWaveform()) != 64 {
		t.Fatalf("expected Seconds=7 and 64-byte waveform on normal voice_note")
	}
	vo := buildMediaE2EMessage("voice_note", "audio/ogg; codecs=opus", "n.ogg", "", up, nil, true)
	applyAudioMetadata(vo, secs, wf)
	voAM := vo.GetViewOnceMessageV2Extension().GetMessage().GetAudioMessage()
	if voAM.GetSeconds() != 7 || len(voAM.GetWaveform()) != 64 {
		t.Fatalf("expected Seconds=7 and 64-byte waveform on view-once voice_note")
	}
}

func TestPrepareVoiceNoteMissingFFmpegAndNativeOgg(t *testing.T) {
	ctx := context.Background()
	noFFmpeg := func(string) (string, error) { return "", errors.New("not found") }

	// Non-Opus without ffmpeg returns a clear actionable error instead of uploading broken audio.
	_, _, _, _, _, err := prepareVoiceNoteAudioWithLookPath(ctx, "note.mp3", []byte("ID3fake"), "audio/mpeg", ".mp3", noFFmpeg)
	if err == nil || !strings.Contains(err.Error(), "install ffmpeg") || !strings.Contains(err.Error(), "OGG Opus") {
		t.Fatalf("expected helpful ffmpeg error for mp3 voice_note, got %v", err)
	}

	// Native Ogg Opus works cleanly even without ffmpeg, returning exact duration & fallback waveform.
	ogg := buildSyntheticOggOpus(4)
	out, mime, conv, secs, wf, err := prepareVoiceNoteAudioWithLookPath(ctx, "note.ogg", ogg, "audio/ogg", ".ogg", noFFmpeg)
	if err != nil {
		t.Fatalf("native ogg opus failed without ffmpeg: %v", err)
	}
	if conv || mime != "audio/ogg; codecs=opus" || secs != 4 || len(wf) != 64 || !bytes.Equal(out, ogg) {
		t.Fatalf("unexpected native ogg result: conv=%v mime=%q secs=%d wfLen=%d", conv, mime, secs, len(wf))
	}
}

func TestPrepareVoiceNoteFFmpegTranscodesWAV(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed in test environment")
	}
	// Write a valid 2-second 16kHz mono PCM WAV file and verify automatic transcode to OGG Opus.
	dir := t.TempDir()
	wavPath := filepath.Join(dir, "sample.wav")
	const sampleRate = 16000
	const nSamples = sampleRate * 2
	dataBytes := nSamples * 2

	var buf bytes.Buffer
	buf.WriteString("RIFF")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(36+dataBytes))
	buf.WriteString("WAVEfmt ")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(16))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1)) // PCM
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1)) // mono
	_ = binary.Write(&buf, binary.LittleEndian, uint32(sampleRate))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(sampleRate*2))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(2))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(16))
	buf.WriteString("data")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(dataBytes))
	for i := 0; i < nSamples; i++ {
		s := int16(math.Sin(float64(i)*2*math.Pi*440/sampleRate) * 16000)
		_ = binary.Write(&buf, binary.LittleEndian, s)
	}
	if err := os.WriteFile(wavPath, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write wav: %v", err)
	}

	out, mime, conv, secs, wf, err := prepareVoiceNoteAudio(context.Background(), wavPath, buf.Bytes(), "audio/wav", ".wav")
	if err != nil {
		t.Fatalf("ffmpeg transcode wav -> ogg opus failed: %v", err)
	}
	if !conv || !isOggOpus(out) || mime != "audio/ogg; codecs=opus" {
		t.Fatalf("expected converted Ogg Opus output, conv=%v isOpus=%v mime=%q", conv, isOggOpus(out), mime)
	}
	if secs < 1 || secs > 3 {
		t.Fatalf("expected ~2s duration, got %ds", secs)
	}
	if len(wf) != 64 {
		t.Fatalf("expected 64-byte waveform, got %d", len(wf))
	}
}
