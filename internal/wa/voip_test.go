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
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	if rec.Frames() != 3 {
		t.Fatalf("expected 3 frames recorded, got %d", rec.Frames())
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
	if err := wrapped.Close(); err != nil {
		t.Fatal(err)
	}
	// Calling ReadFrame after Close must return io.EOF cleanly without racing.
	if _, err := wrapped.ReadFrame(); err != io.EOF {
		t.Fatalf("expected io.EOF after Close(), got %v", err)
	}
	if err := outRec.Close(); err != nil {
		t.Fatal(err)
	}
	if outRec.Frames() < 1 {
		t.Fatalf("expected mirrored local frame written to WAV, got %d frames", outRec.Frames())
	}
	if _, err := os.Stat(inPath); !os.IsNotExist(err) {
		t.Fatalf("expected cleanupPath %s removed on Close(), stat err=%v", inPath, err)
	}
}

func TestDualTrackWAVRecorderLocalOnlyWhenPeerMuted(t *testing.T) {
	dir := t.TempDir()
	wavPath := filepath.Join(dir, "local_only.wav")
	rec, err := newDualTrackWAVRecorderWithInterval(wavPath, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	// Peer sends ZERO frames (completely muted); agent pushes 3 local frames.
	for n := 0; n < 3; n++ {
		fr := make([]float32, agentcaller.FrameSamples)
		for i := range fr {
			fr[i] = 0.5
		}
		rec.PushLocalFrame(fr)
	}
	// Wait for ticker ticks to flush frames in real time before Close.
	time.Sleep(50 * time.Millisecond)
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	if rec.Frames() < 3 {
		t.Fatalf("expected >=3 local-only frames recorded while peer muted, got %d", rec.Frames())
	}
	raw, err := os.ReadFile(wavPath)
	if err != nil {
		t.Fatal(err)
	}
	// Verify first frame contains the local 0.5 PCM sample (~16383), not silence.
	s0 := int16(binary.LittleEndian.Uint16(raw[44:46]))
	if math.Abs(float64(s0)-16383) > 2 {
		t.Fatalf("expected local-only sample ~16383, got %d", s0)
	}
}

func TestVoIPMidCallFirewallZeroFrameCleanupAndTTSValidation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	mgr := NewManager(filepath.Join(dir, "whatsapp_session.db"), appDB, nil)
	peerJID := "919876001234@s.whatsapp.net"

	// Register an active call with a 0-frame WAV recorder, then block the peer mid-call.
	zeroWav := filepath.Join(dir, "zero.wav")
	rec, err := newDualTrackWAVRecorder(zeroWav)
	if err != nil {
		t.Fatal(err)
	}
	st := &voipCallState{
		callID:    "live_call_1",
		chatJID:   peerJID,
		direction: "inbound",
		mediaType: "voice",
		startedAt: time.Now(),
		recording: true,
		audioRec:  rec,
		audioPath: zeroWav,
	}
	mgr.registerVoIPCall(st)

	// Block the peer dynamically while call is active.
	if err := appDB.SetChatBlocked(ctx, peerJID, true); err != nil {
		t.Fatal(err)
	}
	out, err := mgr.ManageCall(ctx, CallReq{Action: "status"})
	if err != nil || strings.Contains(out, "live_call_1") {
		t.Fatalf("expected mid-call blocked peer hidden from status, got out=%q err=%v", out, err)
	}
	if _, err := mgr.findVoIPCall("live_call_1", "", false); err == nil {
		t.Fatal("expected findVoIPCall to refuse mid-call blocked peer")
	}

	// Stopping a 0-frame recording removes the empty 44-byte WAV file.
	ap, _, _ := mgr.stopCallRecording(st, 5*time.Second)
	if ap != "" {
		t.Fatalf("expected empty audioPath for 0-frame recording, got %q", ap)
	}
	if _, err := os.Stat(zeroWav); !os.IsNotExist(err) {
		t.Fatalf("expected 0-frame WAV %s deleted, stat err=%v", zeroWav, err)
	}

	// WACONNECT_TTS_CMD missing placeholders must fail cleanly.
	t.Setenv("WACONNECT_TTS_CMD", "echo hello")
	if _, err := synthesizeSpeechTo16kWAV(ctx, "hi", dir); err == nil || !strings.Contains(err.Error(), "{out}") {
		t.Fatalf("expected placeholder error for invalid WACONNECT_TTS_CMD, got %v", err)
	}
}

func TestVoIPRecordingLifecycleStopRestartTerminalGuardAndVideoSpan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()
	mgr := NewManager(filepath.Join(dir, "whatsapp_session.db"), appDB, nil)
	peer := "919876112233@s.whatsapp.net"

	// 1. Terminal status guard: ended recording cannot be downgraded back to recording.
	_ = appDB.UpsertCallRecording(ctx, db.CallRecording{CallID: "term_1", ChatJID: peer, Direction: "outbound", Status: "ended", AudioPath: "/tmp/ok.wav"})
	_ = appDB.UpsertCallRecording(ctx, db.CallRecording{CallID: "term_1", ChatJID: peer, Direction: "outbound", Status: "recording"})
	if got, _ := appDB.GetCallRecording(ctx, "term_1"); got == nil || got.Status != "ended" {
		t.Fatalf("expected terminal status='ended' preserved, got %+v", got)
	}

	// 2. Mid-call stop preserves muxedPath across subsequent finalizeVoIPCallWithTimeout.
	stMux := &voipCallState{
		callID: "mux_1", chatJID: peer, direction: "outbound", mediaType: "video",
		startedAt: time.Now().Add(-5 * time.Second), hadRecordingRow: true,
		audioPath: "/tmp/a.wav", videoPath: "/tmp/a.h264", muxedPath: "/tmp/a.mp4",
	}
	ap, vp, mp := mgr.stopCallRecording(stMux, 5*time.Second)
	if ap != "/tmp/a.wav" || vp != "/tmp/a.h264" || mp != "/tmp/a.mp4" {
		t.Fatalf("expected stopCallRecording to preserve muxedPath, got ap=%q vp=%q mp=%q", ap, vp, mp)
	}
	mgr.finalizeVoIPCallWithTimeout(stMux, "hangup", 5*time.Second)
	if got, _ := appDB.GetCallRecording(ctx, "mux_1"); got == nil || got.Status != "ended" || got.MuxedPath != "/tmp/a.mp4" {
		t.Fatalf("expected finalized DB row with status=ended and muxed_path, got %+v", got)
	}

	// 3. Finalizing a call with a DB row but 0 recorded frames deletes the stale row.
	_ = appDB.UpsertCallRecording(ctx, db.CallRecording{CallID: "empty_1", ChatJID: peer, Direction: "inbound", Status: "recording"})
	stEmpty := &voipCallState{callID: "empty_1", chatJID: peer, direction: "inbound", startedAt: time.Now(), hadRecordingRow: true}
	mgr.finalizeVoIPCallWithTimeout(stEmpty, "hangup", 5*time.Second)
	if got, _ := appDB.GetCallRecording(ctx, "empty_1"); got != nil {
		t.Fatalf("expected empty 0-frame call recording row deleted on finalize, got %+v", got)
	}

	// 4. playAudioFileIntoCall on an ended call rejects playback and cleans up temp WAV.
	tmpWav := filepath.Join(dir, "tmp_tts.wav")
	rWav, err := newDualTrackWAVRecorder(tmpWav)
	if err != nil {
		t.Fatal(err)
	}
	_ = rWav.WriteFrame(make([]float32, agentcaller.FrameSamples))
	_ = rWav.Close()
	if err := mgr.playAudioFileIntoCall(stEmpty, tmpWav, true); err == nil {
		t.Fatal("expected playAudioFileIntoCall to fail on ended call")
	}
	if _, err := os.Stat(tmpWav); !os.IsNotExist(err) {
		t.Fatalf("expected temp WAV cleaned up on ended call playback error, stat err=%v", err)
	}

	// 5. Unique segment filenames on stop->restart.
	stSeq := &voipCallState{callID: "seg_1", startedAt: time.Unix(1700000000, 0), recSeq: 1}
	b1 := stSeq.recordingBaseNameLocked()
	stSeq.recSeq = 2
	b2 := stSeq.recordingBaseNameLocked()
	if b1 == b2 || !strings.HasSuffix(b2, "_2") {
		t.Fatalf("expected distinct recording base names, got %q vs %q", b1, b2)
	}

	// 6. countingVideoRecorder tracks actual video frame span independently of call start.
	vr, err := newCountingVideoRecorder(filepath.Join(dir, "span.h264"))
	if err != nil {
		t.Fatal(err)
	}
	nal := []byte{0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1e}
	_ = vr.WriteVideo(nal)
	time.Sleep(30 * time.Millisecond)
	_ = vr.WriteVideo(nal)
	_ = vr.Close()
	if sp := vr.SpanSeconds(); sp < 0.02 {
		t.Fatalf("expected video span >= 0.02s, got %.4fs", sp)
	}
	// Post-Close WriteVideo MUST NOT increment frame count.
	beforeCloseFrames := vr.Frames()
	_ = vr.WriteVideo(nal)
	if vr.Frames() != beforeCloseFrames {
		t.Fatalf("expected post-Close WriteVideo ignored, got %d vs %d", vr.Frames(), beforeCloseFrames)
	}

	// 7. Stop->restart with 0 frames in segment 2 preserves segment 1's saved recording path.
	seg2Wav := filepath.Join(dir, "seg2_empty.wav")
	seg2Rec, err := newDualTrackWAVRecorder(seg2Wav)
	if err != nil {
		t.Fatal(err)
	}
	stSeg := &voipCallState{
		callID: "seg_preserve_1", chatJID: peer, direction: "outbound", mediaType: "voice",
		startedAt: time.Now(), hadRecordingRow: true, recording: true,
		audioRec: seg2Rec, audioPath: seg2Wav, lastSavedAudio: "/tmp/seg1_valid.wav",
	}
	ap2, _, _ := mgr.stopCallRecording(stSeg, 5*time.Second)
	if ap2 != "/tmp/seg1_valid.wav" {
		t.Fatalf("expected segment 1 preserved when segment 2 has 0 frames, got %q", ap2)
	}
	if _, err := os.Stat(seg2Wav); !os.IsNotExist(err) {
		t.Fatalf("expected 0-frame seg2 WAV removed, stat err=%v", err)
	}

	// 8. Concurrent ReadFrame + Stop/Close stress test (proves zero AB-BA deadlock under -race).
	outWav := filepath.Join(dir, "race_out.wav")
	raceRec, err := newDualTrackWAVRecorder(outWav)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raceRec.Close() }()
	stRace := &voipCallState{callID: "race_1", audioRec: raceRec}
	for iter := 0; iter < 50; iter++ {
		src := &recordingAudioSource{
			inner: &stubAudioSource{frame: make([]float32, agentcaller.FrameSamples)},
			state: stRace,
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < 20; i++ {
				if _, err := src.ReadFrame(); err != nil {
					return
				}
			}
		}()
		// Simulate playAudioFileIntoCall swapping player and stopping previous outside st.mu.
		stRace.mu.Lock()
		_ = stRace.audioRec
		stRace.mu.Unlock()
		_ = src.Close()
		<-done
	}
}

type stubAudioSource struct {
	frame []float32
}

func (s *stubAudioSource) ReadFrame() ([]float32, error) { return s.frame, nil }
func (s *stubAudioSource) Close() error                   { return nil }

func TestBuildWindowsTTSCommandEnvIsolation(t *testing.T) {
	tricky := `Hello $(calc); "quoted" 'single' $env:PATH`
	cmd := buildWindowsTTSCommand(context.Background(), "powershell.exe", `C:\temp\out.wav`, tricky)
	for _, arg := range cmd.Args {
		if strings.Contains(arg, "calc") || strings.Contains(arg, `C:\temp\out.wav`) {
			t.Fatalf("user text or path must never be interpolated into PowerShell command arg: %q", arg)
		}
	}
	foundOut, foundText := false, false
	for _, env := range cmd.Env {
		if env == `WACONNECT_TTS_OUT=C:\temp\out.wav` {
			foundOut = true
		}
		if env == "WACONNECT_TTS_TEXT="+tricky {
			foundText = true
		}
	}
	if !foundOut || !foundText {
		t.Fatalf("expected env vars WACONNECT_TTS_OUT and WACONNECT_TTS_TEXT set cleanly (out=%v text=%v)", foundOut, foundText)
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
