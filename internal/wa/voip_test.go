package wa

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/rotsch-repos/agentcaller"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestVoIPClientHooksRealWhatsmeowStore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	mgr := NewManager(filepath.Join(dir, "whatsmeow.db"), appDB, nil)
	mgr.mu.Lock()
	err = mgr.openClientLocked(ctx)
	mgr.mu.Unlock()
	if err != nil {
		t.Fatalf("openClientLocked with agentcaller.NewClient failed: %v", err)
	}
	if mgr.voipClient == nil {
		t.Fatal("expected voipClient initialized before Connect()")
	}
	// Verify status works before Connect and Close() tears down cleanly with zero races.
	out, err := mgr.ManageCall(ctx, CallReq{Action: "status"})
	if err != nil || !strings.Contains(out, "VoIP calls active: 0") {
		t.Fatalf("unexpected ManageCall(status): out=%q err=%v", out, err)
	}
	mgr.Close()
}

func TestDualTrackWAVRecorderMixingAndHeader(t *testing.T) {
	dir := t.TempDir()
	wavPath := filepath.Join(dir, "dual.wav")
	rec, err := newDualTrackWAVRecorder(wavPath)
	if err != nil {
		t.Fatal(err)
	}

	// Frame 1: peer=0.25, local=0.25 -> mixed=0.50 (~16383).
	// Frame 2: peer=0.80, local=0.80 -> clamped to +1.0 (32767).
	// Frame 3: peer=-0.50, no local -> -0.50 (~-16383).
	fPeer1 := make([]float32, agentcaller.FrameSamples)
	fLocal1 := make([]float32, agentcaller.FrameSamples)
	fPeer2 := make([]float32, agentcaller.FrameSamples)
	fLocal2 := make([]float32, agentcaller.FrameSamples)
	fPeer3 := make([]float32, agentcaller.FrameSamples)
	for i := range fPeer1 {
		fPeer1[i] = 0.25
		fLocal1[i] = 0.25
		fPeer2[i] = 0.80
		fLocal2[i] = 0.80
		fPeer3[i] = -0.50
	}

	rec.PushLocalFrame(fLocal1)
	rec.PushLocalFrame(fLocal2)
	if err := rec.WriteFrame(fPeer1); err != nil {
		t.Fatal(err)
	}
	if err := rec.WriteFrame(fPeer2); err != nil {
		t.Fatal(err)
	}
	if err := rec.WriteFrame(fPeer3); err != nil {
		t.Fatal(err)
	}
	if rec.Frames() != 3 {
		t.Fatalf("expected 3 frames recorded, got %d", rec.Frames())
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent second Close().
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(wavPath)
	if err != nil {
		t.Fatal(err)
	}
	wantData := uint32(3 * agentcaller.FrameSamples * 2)
	if uint32(len(raw)) != 44+wantData {
		t.Fatalf("unexpected WAV byte length: got %d, want %d", len(raw), 44+wantData)
	}
	if string(raw[0:4]) != "RIFF" || string(raw[8:12]) != "WAVE" || string(raw[36:40]) != "data" {
		t.Fatalf("invalid WAV magic header: %q", string(raw[:12]))
	}
	if gotSR := binary.LittleEndian.Uint32(raw[24:28]); gotSR != agentcaller.SampleRate {
		t.Fatalf("sample rate = %d, want %d", gotSR, agentcaller.SampleRate)
	}
	if gotDataLen := binary.LittleEndian.Uint32(raw[40:44]); gotDataLen != wantData {
		t.Fatalf("WAV data chunk length = %d, want %d", gotDataLen, wantData)
	}

	s1 := int16(binary.LittleEndian.Uint16(raw[44:46]))
	if math.Abs(float64(s1)-16383) > 2 {
		t.Fatalf("frame 1 mixed sample = %d, want ~16383", s1)
	}
	s2 := int16(binary.LittleEndian.Uint16(raw[44+agentcaller.FrameSamples*2 : 46+agentcaller.FrameSamples*2]))
	if s2 != 32767 {
		t.Fatalf("frame 2 clamped sample = %d, want 32767", s2)
	}
	s3 := int16(binary.LittleEndian.Uint16(raw[44+2*agentcaller.FrameSamples*2 : 46+2*agentcaller.FrameSamples*2]))
	if math.Abs(float64(s3)+16383) > 2 {
		t.Fatalf("frame 3 peer-only sample = %d, want ~-16383", s3)
	}

	// Verify agentcaller.WAVFile can read back our generated WAV cleanly.
	src, err := agentcaller.WAVFile(wavPath)
	if err != nil {
		t.Fatalf("agentcaller.WAVFile failed to read dualTrackWAVRecorder output: %v", err)
	}
	defer func() { _ = src.Close() }()
	count := 0
	for {
		fr, err := src.ReadFrame()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ReadFrame error: %v", err)
		}
		if len(fr) != agentcaller.FrameSamples {
			t.Fatalf("ReadFrame len=%d want %d", len(fr), agentcaller.FrameSamples)
		}
		count++
	}
	if count != 3 {
		t.Fatalf("expected 3 frames read back from WAV, got %d", count)
	}
}

func TestRecordingAudioSourceMirrorsAndCleansTempFile(t *testing.T) {
	dir := t.TempDir()
	inPath := filepath.Join(dir, "in.wav")
	recIn, err := newDualTrackWAVRecorder(inPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = recIn.WriteFrame(make([]float32, agentcaller.FrameSamples))
	_ = recIn.Close()

	outPath := filepath.Join(dir, "out.wav")
	outRec, err := newDualTrackWAVRecorder(outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = outRec.Close() }()

	st := &voipCallState{audioRec: outRec}
	rawSrc, err := agentcaller.WAVFile(inPath)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &recordingAudioSource{inner: rawSrc, state: st, cleanupPath: inPath}
	fr, err := wrapped.ReadFrame()
	if err != nil || len(fr) != agentcaller.FrameSamples {
		t.Fatalf("ReadFrame failed: len=%d err=%v", len(fr), err)
	}
	outRec.mu.Lock()
	qLen := len(outRec.txQueue)
	outRec.mu.Unlock()
	if qLen != 1 {
		t.Fatalf("expected 1 mirrored local frame in txQueue, got %d", qLen)
	}
	if err := wrapped.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(inPath); !os.IsNotExist(err) {
		t.Fatalf("expected cleanupPath %s removed on Close(), stat err=%v", inPath, err)
	}
}

func TestSynthesizeSpeechTo16kWAV(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("native macOS say TTS test only runs on darwin")
	}
	dir := t.TempDir()
	wavPath, err := synthesizeSpeechTo16kWAV(context.Background(), "Hello from waconnect version two.", dir)
	if err != nil {
		t.Fatalf("macOS say TTS failed: %v", err)
	}
	defer func() { _ = os.Remove(wavPath) }()

	src, err := agentcaller.WAVFile(wavPath)
	if err != nil {
		t.Fatalf("synthesized TTS WAV not readable by agentcaller.WAVFile: %v", err)
	}
	defer func() { _ = src.Close() }()
	fr, err := src.ReadFrame()
	if err != nil || len(fr) != agentcaller.FrameSamples {
		t.Fatalf("expected readable 16kHz PCM frame from TTS WAV, got len=%d err=%v", len(fr), err)
	}
}

func TestCountingVideoRecorderAndRecordingsQueryFirewall(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	h264Path := filepath.Join(dir, "call.h264")
	vr, err := newCountingVideoRecorder(h264Path)
	if err != nil {
		t.Fatal(err)
	}
	nal := []byte{0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1e}
	if err := vr.WriteVideo(nal); err != nil {
		t.Fatal(err)
	}
	if vr.Frames() != 1 {
		t.Fatalf("expected 1 video frame, got %d", vr.Frames())
	}
	_ = vr.Close()

	// Verify ManageCall(recordings) hides blocked callers.
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()
	now := time.Now().Unix()
	_ = appDB.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "c_vis", ChatJID: "919911223344@s.whatsapp.net", ChatName: "Visible",
		Direction: "outbound", MediaType: "video", StartedAt: now, DurationSec: 12, AudioPath: "/tmp/a.wav", Status: "ended",
	})
	_ = appDB.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "c_hid", ChatJID: "919900000000@s.whatsapp.net", ChatName: "Hidden",
		Direction: "inbound", MediaType: "voice", StartedAt: now, DurationSec: 5, AudioPath: "/tmp/b.wav", Status: "ended",
	})
	_ = appDB.SetChatBlocked(ctx, "919900000000@s.whatsapp.net", true)

	mgr := NewManager(filepath.Join(dir, "whatsmeow.db"), appDB, nil)
	out, err := mgr.ManageCall(ctx, CallReq{Action: "recordings", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "c_vis") || strings.Contains(out, "c_hid") {
		t.Fatalf("recordings output failed firewall check:\n%s", out)
	}
}
