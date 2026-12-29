package wa

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rotsch-repos/agentcaller"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"

	"github.com/airalabs-hq/waconnect/internal/db"
)

// CallReq describes a native VoIP calling, call-recording, media playback, or call-link action.
type CallReq struct {
	Action      string
	ChatJID     string
	CallID      string
	Video       bool
	Record      *bool
	AutoRecord  *bool
	FilePath    string
	Speak       string
	VideoAction string
	Orientation int
	Emoji       string
	InviteLink  string
	Limit       int
}

type voipCallState struct {
	callID    string
	chatJID   string
	chatName  string
	direction string // outbound | inbound
	startedAt time.Time
	call      *agentcaller.Call

	// Lock order invariant: always acquire recOpMu before mu (never mu before recOpMu).
	recOpMu         sync.Mutex
	mu              sync.Mutex
	mediaType       string // voice | video
	blocked         bool
	recording       bool
	hadRecordingRow bool
	recSeq          int
	recordDisabled  bool
	audioPath       string
	videoPath       string
	muxedPath       string
	lastSavedAudio  string
	lastSavedVideo  string
	lastSavedMuxed  string
	audioRec        *dualTrackWAVRecorder
	videoRec        *countingVideoRecorder
	player          *agentcaller.Player
	pendingSpeak    string
	pendingFile     string
	ready           bool
	ended           bool
	endReason       string
	lastReaction    string
	finalizeTimeout time.Duration
	doneCh          chan struct{}
	readyOnce       sync.Once
}

// initVoIPLocked attaches the pure-Go agentcaller VoIP stack to cli BEFORE cli.Connect()
// so the <ack>/<call> signaling hooks are installed before the WebSocket receive loop starts.
func (m *Manager) initVoIPLocked(cli *whatsmeow.Client) {
	if cli == nil {
		m.voipClient = nil
		return
	}
	vc := agentcaller.NewClient(cli)
	vc.OnIncomingCall(m.handleIncomingVoIPCall)
	m.voipClient = vc
}

func (m *Manager) closeAllVoIPCalls() {
	m.voipMu.Lock()
	calls := make([]*voipCallState, 0, len(m.voipCalls))
	for _, st := range m.voipCalls {
		calls = append(calls, st)
	}
	m.voipCalls = make(map[string]*voipCallState)
	m.voipMu.Unlock()

	for _, st := range calls {
		st.mu.Lock()
		st.finalizeTimeout = 5 * time.Second
		ended := st.ended
		st.mu.Unlock()
		if st.call != nil && !ended {
			_ = st.call.Hangup()
		}
		m.finalizeVoIPCallWithTimeout(st, "daemon_shutdown", 5*time.Second)
	}
}

func (st *voipCallState) isEnded() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ended
}

func (st *voipCallState) getMediaType() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.mediaType
}

func (st *voipCallState) getAudioPath() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.audioPath
}

func (m *Manager) resolveLID(jid string) string {
	if m.db == nil {
		return strings.TrimSpace(jid)
	}
	return m.db.ResolveLID(jid)
}

func (m *Manager) chatName(jid string) string {
	if m.db == nil {
		return ""
	}
	return m.db.ChatName(jid)
}

func (m *Manager) checkCallSendAllowed(st *voipCallState) error {
	if st == nil {
		return nil
	}
	var jids []string
	if st.chatJID != "" {
		jids = append(jids, st.chatJID)
	}
	if st.call != nil {
		if peer := st.call.Peer().ToNonAD().String(); peer != "" {
			jids = append(jids, peer)
		}
	}
	return m.checkSendAllowed(jids...)
}

func (m *Manager) isCallBlocked(st *voipCallState) bool {
	if st == nil {
		return false
	}
	st.mu.Lock()
	blk := st.blocked
	st.mu.Unlock()
	if blk {
		return true
	}
	if m.db == nil {
		return false
	}
	if st.chatJID != "" && m.db.IsBlocked(st.chatJID) {
		return true
	}
	if st.call != nil {
		if peer := st.call.Peer().ToNonAD().String(); peer != "" && m.db.IsBlocked(peer) {
			return true
		}
	}
	return false
}

func (m *Manager) recordingsDir() string {
	base := m.dataDirPath()
	if base == "" {
		base = filepath.Join(os.TempDir(), "waconnect")
	}
	return filepath.Join(base, "recordings")
}

func (m *Manager) handleIncomingVoIPCall(call *agentcaller.Call) {
	if call == nil {
		return
	}
	ctx := m.lifecycleCtx()
	peerJID := m.normalizeJID(ctx, call.Peer(), nil)
	if peerJID == "" {
		peerJID = call.Peer().ToNonAD().String()
	}
	blocked := m.db != nil && (m.db.IsBlocked(peerJID) || m.db.IsBlocked(call.Peer().ToNonAD().String()))
	mediaType := "voice"
	if call.IsVideo() {
		mediaType = "video"
	}
	chatName := ""
	if m.db != nil && !blocked {
		chatName = m.db.ChatName(peerJID)
	}
	st := &voipCallState{
		callID:    call.ID(),
		chatJID:   peerJID,
		chatName:  chatName,
		direction: "inbound",
		mediaType: mediaType,
		startedAt: time.Now(),
		blocked:   blocked,
		call:      call,
	}
	m.registerVoIPCall(st)
	m.wireVoIPCallCallbacks(st)
	if call.State() == agentcaller.CallPhaseEnded {
		m.finalizeVoIPCall(st, "ended")
		return
	}

	if !blocked {
		m.EmitEvent(LiveEvent{
			Type:      "call_incoming",
			ChatJID:   peerJID,
			ChatName:  chatName,
			SenderJID: peerJID,
			MessageID: "call_" + call.ID(),
			MsgType:   "call",
			Body:      fmt.Sprintf("[Incoming %s call (call_id:%s) — answer with wa_call(action='answer', call_id='%s')]", mediaType, call.ID(), call.ID()),
			Timestamp: st.startedAt.Unix(),
		})
	}
}

func (m *Manager) registerVoIPCall(st *voipCallState) {
	m.voipMu.Lock()
	if m.voipCalls == nil {
		m.voipCalls = make(map[string]*voipCallState)
	}
	// Prune ended calls older than 10 minutes so the map never grows unbounded.
	cutoff := time.Now().Add(-10 * time.Minute)
	for id, old := range m.voipCalls {
		if old.isEnded() && old.startedAt.Before(cutoff) {
			delete(m.voipCalls, id)
		}
	}
	m.voipCalls[st.callID] = st
	m.voipMu.Unlock()
}

func (m *Manager) triggerVoIPCallReady(st *voipCallState) {
	if st == nil || st.call == nil {
		return
	}
	st.readyOnce.Do(func() {
		st.mu.Lock()
		st.ready = true
		pendingSpeak := st.pendingSpeak
		pendingFile := st.pendingFile
		st.pendingSpeak = ""
		st.pendingFile = ""
		alreadyRec := st.recording
		recDisabled := st.recordDisabled
		mt := st.mediaType
		st.mu.Unlock()

		blocked := m.isCallBlocked(st)
		if !alreadyRec && !recDisabled && !blocked && m.autoRecord.Load() {
			_ = m.startCallRecording(st, st.call.IsVideo() || mt == "video")
		}
		if !blocked {
			if pendingFile != "" {
				_ = m.playAudioFileIntoCall(st, pendingFile, false)
			} else if pendingSpeak != "" {
				_ = m.speakTextIntoCall(m.lifecycleCtx(), st, pendingSpeak)
			}
			m.EmitEvent(LiveEvent{
				Type:      "call_active",
				ChatJID:   st.chatJID,
				ChatName:  st.chatName,
				MessageID: "call_" + st.callID,
				MsgType:   "call",
				Body:      fmt.Sprintf("[%s %s call active (call_id:%s)]", st.direction, mt, st.callID),
				Timestamp: time.Now().Unix(),
			})
		}
	})
}

func (m *Manager) wireVoIPCallCallbacks(st *voipCallState) {
	call := st.call
	if call == nil {
		return
	}
	call.ConcealLosses(true)

	call.OnReady(func() {
		m.triggerVoIPCallReady(st)
	})

	call.OnVideoState(func(vs agentcaller.VideoState) {
		st.mu.Lock()
		if vs.Active || vs.Upgrade {
			st.mediaType = "video"
		}
		recOn := st.recording
		hasVidRec := st.videoRec != nil
		st.mu.Unlock()
		if (vs.Active || vs.Upgrade) && recOn && !hasVidRec && !m.isCallBlocked(st) {
			_ = m.attachVideoRecorder(st)
		}
	})

	call.OnReaction(func(rx agentcaller.CallReaction) {
		st.mu.Lock()
		st.lastReaction = rx.Emoji
		st.mu.Unlock()
		if !m.isCallBlocked(st) && rx.Emoji != "" {
			m.EmitEvent(LiveEvent{
				Type:      "call_reaction",
				ChatJID:   st.chatJID,
				ChatName:  st.chatName,
				MessageID: "call_" + st.callID,
				MsgType:   "call",
				Body:      rx.Emoji,
				Timestamp: time.Now().Unix(),
			})
		}
	})

	call.OnEnd(func(reason string) {
		m.finalizeVoIPCall(st, reason)
	})
}

func (st *voipCallState) recordingBaseNameLocked() string {
	base := fmt.Sprintf("call_%s_%d", safePathToken(st.callID, "voip"), st.startedAt.Unix())
	if st.recSeq > 1 {
		base = fmt.Sprintf("%s_%d", base, st.recSeq)
	}
	return base
}

func (m *Manager) startCallRecording(st *voipCallState, includeVideo bool) error {
	if st == nil || st.call == nil || m.isCallBlocked(st) {
		return nil
	}
	st.recOpMu.Lock()
	defer st.recOpMu.Unlock()

	recDir := m.recordingsDir()
	if err := os.MkdirAll(recDir, 0o700); err != nil {
		return fmt.Errorf("create recordings dir: %w", err)
	}

	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return fmt.Errorf("call %s has already ended", st.callID)
	}
	if st.recording && st.audioRec != nil {
		needVid := includeVideo && st.videoRec == nil
		st.mu.Unlock()
		if needVid {
			return m.attachVideoRecorderLocked(st)
		}
		return nil
	}
	st.recSeq++
	audioPath := filepath.Join(recDir, st.recordingBaseNameLocked()+".wav")
	audioRec, err := newDualTrackWAVRecorder(audioPath)
	if err != nil {
		st.recSeq--
		st.mu.Unlock()
		return fmt.Errorf("start audio call recorder: %w", err)
	}
	st.audioRec = audioRec
	st.audioPath = audioPath
	st.videoPath = ""
	st.muxedPath = ""
	st.recording = true
	st.hadRecordingRow = true
	st.recordDisabled = false
	mt := st.mediaType
	st.mu.Unlock()

	st.call.Receive(audioRec)
	if includeVideo {
		_ = m.attachVideoRecorderLocked(st)
	}
	if st.isEnded() {
		_, _, _ = m.stopCallRecordingLocked(st, 5*time.Second)
		return fmt.Errorf("call %s has already ended", st.callID)
	}

	if m.db != nil {
		_ = m.db.UpsertCallRecording(context.Background(), db.CallRecording{
			CallID:    st.callID,
			ChatJID:   st.chatJID,
			ChatName:  st.chatName,
			Direction: st.direction,
			MediaType: mt,
			StartedAt: st.startedAt.Unix(),
			AudioPath: audioPath,
			VideoPath: st.getVideoPath(),
			Status:    "recording",
		})
	}
	return nil
}

func (st *voipCallState) getVideoPath() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.videoPath
}

func (m *Manager) attachVideoRecorder(st *voipCallState) error {
	if st == nil || st.call == nil || m.isCallBlocked(st) {
		return nil
	}
	st.recOpMu.Lock()
	defer st.recOpMu.Unlock()
	return m.attachVideoRecorderLocked(st)
}

func (m *Manager) attachVideoRecorderLocked(st *voipCallState) error {
	if st == nil || st.call == nil || m.isCallBlocked(st) {
		return nil
	}
	recDir := m.recordingsDir()
	if err := os.MkdirAll(recDir, 0o700); err != nil {
		return err
	}

	st.mu.Lock()
	if st.ended || !st.recording || st.videoRec != nil {
		st.mu.Unlock()
		return nil
	}
	if st.recSeq == 0 {
		st.recSeq = 1
	}
	videoPath := filepath.Join(recDir, st.recordingBaseNameLocked()+".h264")
	vr, err := newCountingVideoRecorder(videoPath)
	if err != nil {
		st.mu.Unlock()
		return err
	}
	st.videoRec = vr
	st.videoPath = videoPath
	st.mu.Unlock()

	st.call.ReceiveVideo(vr)
	if st.isEnded() {
		st.call.ReceiveVideo(nil)
		_ = vr.Close()
		if vr.Frames() == 0 {
			_ = os.Remove(videoPath)
			st.mu.Lock()
			if st.videoPath == videoPath {
				st.videoPath = ""
			}
			st.videoRec = nil
			st.mu.Unlock()
		}
	}
	return nil
}

func (m *Manager) stopCallRecording(st *voipCallState, muxTimeout time.Duration) (audioPath, videoPath, muxedPath string) {
	if st == nil {
		return "", "", ""
	}
	st.recOpMu.Lock()
	defer st.recOpMu.Unlock()
	return m.stopCallRecordingLocked(st, muxTimeout)
}

func (m *Manager) stopCallRecordingLocked(st *voipCallState, muxTimeout time.Duration) (audioPath, videoPath, muxedPath string) {
	if st == nil {
		return "", "", ""
	}
	st.mu.Lock()
	audioRec := st.audioRec
	videoRec := st.videoRec
	audioPath = st.audioPath
	videoPath = st.videoPath
	muxedPath = st.muxedPath
	prevAudio := st.lastSavedAudio
	prevVideo := st.lastSavedVideo
	prevMuxed := st.lastSavedMuxed
	st.audioRec = nil
	st.videoRec = nil
	st.recording = false
	st.mu.Unlock()

	if st.call != nil {
		st.call.Receive(nil)
		st.call.ReceiveVideo(nil)
	}
	var audioFrames int64
	if audioRec != nil {
		_ = audioRec.Close()
		audioFrames = audioRec.Frames()
		if audioFrames == 0 && audioPath != "" {
			_ = os.Remove(audioPath)
			st.mu.Lock()
			if st.audioPath == audioPath {
				st.audioPath = ""
			}
			st.mu.Unlock()
			audioPath = ""
		}
	}
	var videoFrames int64
	var videoSpan float64
	if videoRec != nil {
		_ = videoRec.Close()
		videoFrames = videoRec.Frames()
		videoSpan = videoRec.SpanSeconds()
		if videoFrames == 0 && videoPath != "" {
			_ = os.Remove(videoPath)
			st.mu.Lock()
			if st.videoPath == videoPath {
				st.videoPath = ""
			}
			st.mu.Unlock()
			videoPath = ""
		}
	}
	if videoFrames > 0 && videoPath != "" && audioPath != "" {
		mp4Path := strings.TrimSuffix(audioPath, ".wav") + ".mp4"
		fps := 15.0
		if videoFrames >= 2 && videoSpan > 0.2 {
			fps = float64(videoFrames-1) / videoSpan
			if fps < 1 {
				fps = 1
			} else if fps > 30 {
				fps = 30
			}
		}
		if muxTimeout <= 0 {
			muxTimeout = 45 * time.Second
		}
		muxCtx, cancel := context.WithTimeout(context.Background(), muxTimeout)
		err := muxCallAVToMP4(muxCtx, videoPath, audioPath, mp4Path, fps)
		cancel()
		if err == nil {
			muxedPath = mp4Path
			st.mu.Lock()
			st.muxedPath = mp4Path
			st.mu.Unlock()
		}
	}

	// Preserve any previously saved segment if a restarted segment captured 0 frames.
	if audioPath != "" || videoPath != "" || muxedPath != "" {
		st.mu.Lock()
		st.lastSavedAudio = audioPath
		st.lastSavedVideo = videoPath
		st.lastSavedMuxed = muxedPath
		st.mu.Unlock()
	} else if prevAudio != "" || prevVideo != "" || prevMuxed != "" {
		audioPath, videoPath, muxedPath = prevAudio, prevVideo, prevMuxed
		st.mu.Lock()
		st.audioPath = prevAudio
		st.videoPath = prevVideo
		st.muxedPath = prevMuxed
		st.mu.Unlock()
	}
	return audioPath, videoPath, muxedPath
}

func (m *Manager) finalizeVoIPCall(st *voipCallState, reason string) {
	m.finalizeVoIPCallWithTimeout(st, reason, 45*time.Second)
}

func (m *Manager) finalizeVoIPCallWithTimeout(st *voipCallState, reason string, muxTimeout time.Duration) {
	if st == nil {
		return
	}
	st.mu.Lock()
	if st.ended {
		ch := st.doneCh
		st.mu.Unlock()
		if ch != nil {
			<-ch
		}
		return
	}
	st.ended = true
	st.endReason = reason
	if st.doneCh == nil {
		st.doneCh = make(chan struct{})
	}
	doneCh := st.doneCh
	if st.finalizeTimeout > 0 && (muxTimeout <= 0 || st.finalizeTimeout < muxTimeout) {
		muxTimeout = st.finalizeTimeout
	}
	pl := st.player
	st.player = nil
	mt := st.mediaType
	st.mu.Unlock()
	defer close(doneCh)

	if pl != nil {
		pl.Stop()
	}

	st.recOpMu.Lock()
	audioPath, videoPath, muxedPath := m.stopCallRecordingLocked(st, muxTimeout)
	st.mu.Lock()
	hadRec := st.hadRecordingRow || st.lastSavedAudio != "" || st.lastSavedVideo != "" || st.lastSavedMuxed != "" || audioPath != "" || videoPath != "" || muxedPath != ""
	st.mu.Unlock()
	endedAt := time.Now()
	durSec := int(endedAt.Sub(st.startedAt).Seconds())
	if durSec < 0 {
		durSec = 0
	}

	blocked := m.isCallBlocked(st)
	if m.db != nil && !blocked && hadRec {
		if audioPath == "" && videoPath == "" && muxedPath == "" {
			_ = m.db.DeleteCallRecording(context.Background(), st.callID)
			st.mu.Lock()
			st.hadRecordingRow = false
			st.mu.Unlock()
		} else {
			status := "ended"
			if reason == "rejected" {
				status = "rejected"
			}
			_ = m.db.UpsertCallRecording(context.Background(), db.CallRecording{
				CallID:      st.callID,
				ChatJID:     st.chatJID,
				ChatName:    st.chatName,
				Direction:   st.direction,
				MediaType:   mt,
				StartedAt:   st.startedAt.Unix(),
				EndedAt:     endedAt.Unix(),
				DurationSec: durSec,
				AudioPath:   audioPath,
				VideoPath:   videoPath,
				MuxedPath:   muxedPath,
				Status:      status,
			})
		}
	}
	st.recOpMu.Unlock()
	if !blocked {
		body := fmt.Sprintf("[Ended %s %s call (%ds, reason:%s, call_id:%s)]", st.direction, mt, durSec, firstNonEmpty(reason, "hangup"), st.callID)
		if muxedPath != "" {
			body += " -> " + muxedPath
		} else if audioPath != "" {
			body += " -> " + audioPath
		}
		m.EmitEvent(LiveEvent{
			Type:      "call_ended",
			ChatJID:   st.chatJID,
			ChatName:  st.chatName,
			MessageID: "call_" + st.callID,
			MsgType:   "call",
			Body:      body,
			Timestamp: endedAt.Unix(),
		})
	}
}

func (m *Manager) findVoIPCall(callID, chatJID string, wantRinging bool) (*voipCallState, error) {
	m.voipMu.Lock()
	var candidates []*voipCallState
	if cid := strings.TrimSpace(callID); cid != "" {
		if st, ok := m.voipCalls[cid]; ok {
			candidates = append(candidates, st)
		}
	} else {
		for _, st := range m.voipCalls {
			candidates = append(candidates, st)
		}
	}
	m.voipMu.Unlock()

	if cid := strings.TrimSpace(callID); cid != "" {
		if len(candidates) == 0 || m.isCallBlocked(candidates[0]) || candidates[0].isEnded() {
			return nil, fmt.Errorf("no active call matched call_id %q", cid)
		}
		return candidates[0], nil
	}
	var best *voipCallState
	for _, st := range candidates {
		if m.isCallBlocked(st) || st.isEnded() {
			continue
		}
		if chatJID != "" && st.chatJID != chatJID {
			continue
		}
		if wantRinging && st.direction != "inbound" {
			continue
		}
		if best == nil || st.startedAt.After(best.startedAt) {
			best = st
		}
	}
	if best == nil {
		return nil, fmt.Errorf("no active call found")
	}
	return best, nil
}

// ManageCall handles native WhatsApp 1:1 voice & video calling, dual-track call recording,
// audio/TTS playback into active calls, video controls, call reactions, and WhatsApp Call Links.
func (m *Manager) ManageCall(ctx context.Context, req CallReq) (string, error) {
	action := strings.ToLower(strings.TrimSpace(req.Action))

	switch action {
	case "status":
		m.voipMu.Lock()
		all := make([]*voipCallState, 0, len(m.voipCalls))
		for _, st := range m.voipCalls {
			all = append(all, st)
		}
		m.voipMu.Unlock()
		var active []*voipCallState
		for _, st := range all {
			if !m.isCallBlocked(st) && !st.isEnded() {
				active = append(active, st)
			}
		}
		var b strings.Builder
		fmt.Fprintf(&b, "VoIP calls active: %d | auto_record=%v", len(active), m.autoRecord.Load())
		for _, st := range active {
			st.mu.Lock()
			rec := st.recording
			mt := st.mediaType
			ap := st.audioPath
			vp := st.videoPath
			rx := st.lastReaction
			st.mu.Unlock()
			phase := "unknown"
			vidInfo := ""
			statsStr := ""
			if st.call != nil {
				phase = st.call.State().String()
				if st.call.IsVideo() || st.call.IsReceivingVideo() || st.call.IsSendingVideo() {
					vidInfo = fmt.Sprintf(" video(rx=%v,tx=%v)", st.call.IsReceivingVideo(), st.call.IsSendingVideo())
				}
				rs := st.call.ReceiveStats()
				if rs.ActiveFrames > 0 {
					statsStr = fmt.Sprintf(" rx_frames=%d", rs.ActiveFrames)
				}
			}
			dur := int(time.Since(st.startedAt).Seconds())
			fmt.Fprintf(&b, "\n- %s | %s %s [%s] %ds | %s%s%s",
				st.callID, st.direction, mt, phase, dur, m.displayJIDLabel(st.chatJID), vidInfo, statsStr)
			if rec {
				fmt.Fprintf(&b, " | recording=%s", ap)
				if vp != "" {
					fmt.Fprintf(&b, " (+video:%s)", vp)
				}
			}
			if rx != "" {
				fmt.Fprintf(&b, " | last_reaction=%s", rx)
			}
		}
		return b.String(), nil

	case "recordings":
		if m.db == nil {
			return "Call recordings store unavailable.", nil
		}
		if cid := strings.TrimSpace(req.CallID); cid != "" {
			rec, err := m.db.GetCallRecording(ctx, cid)
			if err != nil {
				return "", fmt.Errorf("lookup call recording: %w", err)
			}
			if rec == nil {
				return "", fmt.Errorf("call recording %q not found", cid)
			}
			return formatCallRecordingDetail(rec), nil
		}
		lim := req.Limit
		if lim <= 0 || lim > 100 {
			lim = 20
		}
		list, err := m.db.ListCallRecordings(ctx, req.ChatJID, lim)
		if err != nil {
			return "", fmt.Errorf("list call recordings: %w", err)
		}
		if len(list) == 0 {
			return "No recorded WhatsApp calls yet. Place or answer a call with wa_call (recording is enabled by default).", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Recorded WhatsApp calls (%d):", len(list))
		for _, r := range list {
			label := r.ChatJID
			if r.ChatName != "" && r.ChatName != r.ChatJID {
				label = r.ChatName + " (" + r.ChatJID + ")"
			}
			primaryPath := firstNonEmpty(r.MuxedPath, r.AudioPath, r.VideoPath, "(pending)")
			fmt.Fprintf(&b, "\n- %s [%s] %s %s %ds | %s | %s -> %s",
				r.CallID, r.Status, r.Direction, r.MediaType, r.DurationSec,
				time.Unix(r.StartedAt, 0).Local().Format("2006-01-02 15:04"), label, primaryPath)
		}
		return b.String(), nil
	}

	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	m.mu.RLock()
	vc := m.voipClient
	m.mu.RUnlock()
	if vc == nil {
		return "", fmt.Errorf("VoIP call engine not initialized — reconnect WhatsApp first")
	}

	switch action {
	case "link":
		if rawLink := strings.TrimSpace(req.InviteLink); rawLink != "" {
			return m.queryCallLink(ctx, cli, rawLink, req.Video)
		}
		return m.createCallLink(ctx, cli, req.Video)

	case "call":
		target, err := parseTargetJID(m.resolveLID(req.ChatJID))
		if err != nil {
			return "", err
		}
		canonical := target.ToNonAD().String()
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		if target.Server == types.GroupServer || target.Server == types.NewsletterServer {
			return "", fmt.Errorf("native VoIP calling supports 1:1 contacts only (for group calls, create a shareable link with wa_call(action='link', video=%v))", req.Video)
		}
		// Validate optional playback file upfront BEFORE dialing (zero-RAM stat check).
		var validatedFile string
		if fp := strings.TrimSpace(req.FilePath); fp != "" {
			realFP, sErr := m.safeValidateUploadPath(fp, maxUploadBytes)
			if sErr != nil {
				return "", sErr
			}
			validatedFile = realFP
		}
		call, err := vc.CallWithOptions(ctx, canonical, agentcaller.CallOptions{Video: req.Video})
		if err != nil {
			return "", fmt.Errorf("place WhatsApp call failed: %w", err)
		}
		// Re-check resolved peer JID after dialing in case WhatsApp resolved an alias/LID.
		if peerCanon := call.Peer().ToNonAD().String(); peerCanon != "" {
			if err := m.checkSendAllowed(canonical, peerCanon); err != nil {
				_ = call.Hangup()
				return "", err
			}
		}
		mediaType := "voice"
		if req.Video {
			mediaType = "video"
		}
		shouldRecord := true
		if req.Record != nil {
			shouldRecord = *req.Record
		}
		st := &voipCallState{
			callID:         call.ID(),
			chatJID:        canonical,
			chatName:       m.chatName(canonical),
			direction:      "outbound",
			mediaType:      mediaType,
			startedAt:      time.Now(),
			call:           call,
			recordDisabled: !shouldRecord,
			pendingSpeak:   strings.TrimSpace(req.Speak),
			pendingFile:    validatedFile,
		}
		m.registerVoIPCall(st)
		m.wireVoIPCallCallbacks(st)

		if call.State() == agentcaller.CallPhaseEnded {
			m.finalizeVoIPCall(st, "ended")
			return "", fmt.Errorf("call %s ended immediately", call.ID())
		}

		recNote := "recording=off"
		if shouldRecord {
			if rErr := m.startCallRecording(st, req.Video); rErr != nil {
				recNote = fmt.Sprintf("recording_error=%v", rErr)
			} else {
				recNote = fmt.Sprintf("recording -> %s", st.getAudioPath())
				if vp := st.getVideoPath(); vp != "" {
					recNote += " (+video: " + vp + ")"
				}
			}
		}
		if call.State() == agentcaller.CallPhaseActive {
			m.triggerVoIPCallReady(st)
		}
		return fmt.Sprintf("Dialing %s (%s call, call_id:%s) | %s", m.displayJIDLabel(canonical), mediaType, call.ID(), recNote), nil

	case "answer":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), true)
		if err != nil {
			return "", err
		}
		if m.isCallBlocked(st) {
			return "", fmt.Errorf("no active call found")
		}
		if err := m.checkCallSendAllowed(st); err != nil {
			return "", err
		}
		if fp := strings.TrimSpace(req.FilePath); fp != "" {
			realFP, sErr := m.safeValidateUploadPath(fp, maxUploadBytes)
			if sErr != nil {
				return "", sErr
			}
			st.mu.Lock()
			st.pendingFile = realFP
			st.mu.Unlock()
		} else if sp := strings.TrimSpace(req.Speak); sp != "" {
			st.mu.Lock()
			st.pendingSpeak = sp
			st.mu.Unlock()
		}
		shouldRecord := true
		if req.Record != nil {
			shouldRecord = *req.Record
		}
		st.mu.Lock()
		st.recordDisabled = !shouldRecord
		mt := st.mediaType
		st.mu.Unlock()

		recNote := "recording=off"
		startedRec := false
		if shouldRecord {
			if rErr := m.startCallRecording(st, mt == "video" || st.call.IsVideo()); rErr != nil {
				recNote = fmt.Sprintf("recording_error=%v", rErr)
			} else {
				startedRec = true
				recNote = fmt.Sprintf("recording -> %s", st.getAudioPath())
			}
		}
		if err := st.call.Answer(); err != nil {
			if startedRec {
				st.recOpMu.Lock()
				_, _, _ = m.stopCallRecordingLocked(st, 5*time.Second)
				if m.db != nil {
					_ = m.db.DeleteCallRecording(context.Background(), st.callID)
				}
				st.mu.Lock()
				st.hadRecordingRow = false
				st.mu.Unlock()
				st.recOpMu.Unlock()
			}
			return "", fmt.Errorf("answer call %s failed: %w", st.callID, err)
		}
		return fmt.Sprintf("Answered %s call %s from %s | %s", mt, st.callID, m.displayJIDLabel(st.chatJID), recNote), nil

	case "reject":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), true)
		if err == nil && st != nil && st.call != nil {
			if err := m.checkCallSendAllowed(st); err != nil {
				return "", err
			}
			if err := st.call.Reject(); err != nil {
				return "", fmt.Errorf("reject call %s failed: %w", st.callID, err)
			}
			m.finalizeVoIPCall(st, "rejected")
			return fmt.Sprintf("Rejected incoming call %s from %s", st.callID, m.displayJIDLabel(st.chatJID)), nil
		}
		// Fallback to legacy whatsmeow RejectCall for group/non-agentcaller offers.
		return m.ManageChat(ctx, ManageChatReq{Action: "call_reject", ChatJID: req.ChatJID, CallID: req.CallID})

	case "hangup":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), false)
		if err != nil {
			return "", err
		}
		if err := st.call.Hangup(); err != nil {
			return "", fmt.Errorf("hangup call %s failed: %w", st.callID, err)
		}
		m.finalizeVoIPCall(st, "hangup")
		st.mu.Lock()
		ap, vp, mp := st.audioPath, st.videoPath, st.muxedPath
		st.mu.Unlock()
		out := fmt.Sprintf("Hung up call %s (%s)", st.callID, m.displayJIDLabel(st.chatJID))
		if mp != "" {
			out += " | saved MP4: " + mp
		} else if ap != "" {
			out += " | saved WAV: " + ap
			if vp != "" {
				out += " (+H.264: " + vp + ")"
			}
		}
		return out, nil

	case "record":
		var notes []string
		if req.AutoRecord != nil {
			m.autoRecord.Store(*req.AutoRecord)
			notes = append(notes, fmt.Sprintf("auto_record=%v", *req.AutoRecord))
		}
		st, fErr := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), false)
		if fErr != nil {
			if len(notes) > 0 {
				return "Updated call recording config: " + strings.Join(notes, ", "), nil
			}
			return "", fErr
		}
		enable := true
		if req.Record != nil {
			enable = *req.Record
		}
		if enable {
			if err := m.startCallRecording(st, req.Video || st.getMediaType() == "video" || st.call.IsVideo()); err != nil {
				return "", err
			}
			notes = append(notes, fmt.Sprintf("recording call %s -> %s", st.callID, st.getAudioPath()))
		} else {
			st.recOpMu.Lock()
			st.mu.Lock()
			st.recordDisabled = true
			mt := st.mediaType
			st.mu.Unlock()
			ap, vp, mp := m.stopCallRecordingLocked(st, 45*time.Second)
			if m.db != nil && !m.isCallBlocked(st) && !st.isEnded() {
				if ap == "" && vp == "" && mp == "" {
					_ = m.db.DeleteCallRecording(ctx, st.callID)
					st.mu.Lock()
					st.hadRecordingRow = false
					st.mu.Unlock()
				} else {
					_ = m.db.UpsertCallRecording(ctx, db.CallRecording{
						CallID:    st.callID,
						ChatJID:   st.chatJID,
						ChatName:  st.chatName,
						Direction: st.direction,
						MediaType: mt,
						StartedAt: st.startedAt.Unix(),
						AudioPath: ap,
						VideoPath: vp,
						MuxedPath: mp,
						Status:    "stopped",
					})
				}
			}
			st.recOpMu.Unlock()
			saved := firstNonEmpty(mp, ap, vp, "(none)")
			notes = append(notes, fmt.Sprintf("stopped recording call %s (saved: %s)", st.callID, saved))
		}
		return strings.Join(notes, " | "), nil

	case "play":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), false)
		if err != nil {
			return "", err
		}
		if err := m.checkCallSendAllowed(st); err != nil {
			return "", err
		}
		fp := strings.TrimSpace(req.FilePath)
		sp := strings.TrimSpace(req.Speak)
		if fp == "" && sp == "" {
			return "", fmt.Errorf("file_path (.wav/.mp3/.ogg/.opus) or speak text is required for action='play'")
		}
		if fp != "" {
			realFP, sErr := m.safeValidateUploadPath(fp, maxUploadBytes)
			if sErr != nil {
				return "", sErr
			}
			if err := m.playAudioFileIntoCall(st, realFP, false); err != nil {
				return "", err
			}
			return fmt.Sprintf("Playing %s into call %s", filepath.Base(realFP), st.callID), nil
		}
		if err := m.speakTextIntoCall(ctx, st, sp); err != nil {
			return "", err
		}
		return fmt.Sprintf("Speaking text into call %s (%d chars)", st.callID, len(sp)), nil

	case "video":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), false)
		if err != nil {
			return "", err
		}
		if err := m.checkCallSendAllowed(st); err != nil {
			return "", err
		}
		va := strings.ToLower(strings.TrimSpace(req.VideoAction))
		switch va {
		case "start":
			if err := st.call.StartVideo(); err != nil {
				return "", fmt.Errorf("start video failed: %w", err)
			}
			st.mu.Lock()
			st.mediaType = "video"
			rec := st.recording
			st.mu.Unlock()
			if rec {
				_ = m.attachVideoRecorder(st)
			}
			return fmt.Sprintf("Requested video upgrade on call %s", st.callID), nil
		case "accept":
			if err := st.call.AcceptVideo(); err != nil {
				return "", fmt.Errorf("accept video failed: %w", err)
			}
			st.mu.Lock()
			st.mediaType = "video"
			rec := st.recording
			st.mu.Unlock()
			if rec {
				_ = m.attachVideoRecorder(st)
			}
			return fmt.Sprintf("Accepted video upgrade on call %s", st.callID), nil
		case "stop":
			if err := st.call.StopVideo(); err != nil {
				return "", fmt.Errorf("stop video failed: %w", err)
			}
			return fmt.Sprintf("Stopped video on call %s (audio continues)", st.callID), nil
		case "pause":
			if err := st.call.SetVideoEnabled(false); err != nil {
				return "", fmt.Errorf("pause video failed: %w", err)
			}
			return fmt.Sprintf("Paused outgoing video on call %s", st.callID), nil
		case "resume":
			if err := st.call.SetVideoEnabled(true); err != nil {
				return "", fmt.Errorf("resume video failed: %w", err)
			}
			return fmt.Sprintf("Resumed outgoing video on call %s", st.callID), nil
		case "orient":
			if req.Orientation < 0 || req.Orientation > 3 {
				return "", fmt.Errorf("orientation must be 0..3 (x90 degrees)")
			}
			if err := st.call.SetVideoOrientation(req.Orientation); err != nil {
				return "", fmt.Errorf("set video orientation failed: %w", err)
			}
			return fmt.Sprintf("Set video orientation=%d (%d deg) on call %s", req.Orientation, req.Orientation*90, st.callID), nil
		default:
			return "", fmt.Errorf("video_action must be one of: start, accept, stop, pause, resume, orient")
		}

	case "react":
		st, err := m.findVoIPCall(req.CallID, m.resolveLID(req.ChatJID), false)
		if err != nil {
			return "", err
		}
		if err := m.checkCallSendAllowed(st); err != nil {
			return "", err
		}
		emoji := strings.TrimSpace(req.Emoji)
		if emoji == "" {
			return "", fmt.Errorf("emoji is required for action='react'")
		}
		if err := st.call.SendReaction(emoji); err != nil {
			return "", fmt.Errorf("send call reaction failed: %w", err)
		}
		return fmt.Sprintf("Sent call reaction %s in call %s", emoji, st.callID), nil

	default:
		return "", fmt.Errorf("unknown call action %q", req.Action)
	}
}

func (m *Manager) playAudioFileIntoCall(st *voipCallState, path string, deleteOnClose bool) error {
	ext := strings.ToLower(filepath.Ext(path))
	var rawSrc agentcaller.AudioSource
	var err error
	switch ext {
	case ".wav":
		rawSrc, err = agentcaller.WAVFile(path)
	case ".mp3":
		rawSrc, err = agentcaller.MP3File(path)
	case ".ogg", ".opus":
		rawSrc, err = agentcaller.OpusFile(path)
	default:
		// Attempt ffmpeg transcode to 16 kHz mono WAV if available.
		tmpWav, tErr := transcodeAudioTo16kWAV(m.lifecycleCtx(), path, m.recordingsDir())
		if tErr != nil {
			return fmt.Errorf("unsupported audio format %q (supported: .wav, .mp3, .ogg, .opus; ffmpeg fallback failed: %v)", ext, tErr)
		}
		rawSrc, err = agentcaller.WAVFile(tmpWav)
		if err != nil {
			_ = os.Remove(tmpWav)
			return err
		}
		path = tmpWav
		deleteOnClose = true
	}
	if err != nil {
		return fmt.Errorf("open audio %q: %w", filepath.Base(path), err)
	}

	cleanup := ""
	if deleteOnClose {
		cleanup = path
	}
	wrapped := &recordingAudioSource{
		inner:       rawSrc,
		state:       st,
		cleanupPath: cleanup,
	}
	st.mu.Lock()
	if st.ended || st.call == nil {
		st.mu.Unlock()
		_ = wrapped.Close()
		return fmt.Errorf("call %s has already ended", st.callID)
	}
	prev := st.player
	st.player = st.call.Play(wrapped)
	st.mu.Unlock()
	if prev != nil {
		prev.Stop()
	}
	return nil
}

func (m *Manager) speakTextIntoCall(ctx context.Context, st *voipCallState, text string) error {
	wavPath, err := synthesizeSpeechTo16kWAV(ctx, text, m.recordingsDir())
	if err != nil {
		return err
	}
	if err := m.playAudioFileIntoCall(st, wavPath, true); err != nil {
		_ = os.Remove(wavPath)
		return err
	}
	return nil
}

// createCallLink sends WhatsApp's native <call to="@call"><link_create media="audio|video"/></call> stanza.
func (m *Manager) createCallLink(ctx context.Context, cli *whatsmeow.Client, video bool) (string, error) {
	media := "audio"
	urlKind := "voice"
	if video {
		media = "video"
		urlKind = "video"
	}
	reqID := cli.GenerateMessageID()
	respCh := cli.DangerousInternals().WaitResponse(reqID)

	node := waBinary.Node{
		Tag: "call",
		Attrs: waBinary.Attrs{
			"id": reqID,
			"to": types.NewJID("", "call"),
		},
		Content: []waBinary.Node{{
			Tag:   "link_create",
			Attrs: waBinary.Attrs{"media": media},
		}},
	}
	if err := cli.DangerousInternals().SendNode(ctx, node); err != nil {
		cli.DangerousInternals().CancelResponse(reqID, respCh)
		return "", fmt.Errorf("create call link failed: %w", err)
	}

	// Deliberately omit CancelResponse on timeout/cancel (matching whatsmeow's sendIQ):
	// whatsmeow's receiveResponse sends on respCh outside responseWaitersLock, so closing
	// respCh after SendNode succeeds would race and panic with "send on closed channel".
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case resp := <-respCh:
		if resp == nil {
			return "", fmt.Errorf("empty response creating call link")
		}
		if resp.Tag == "xmlstreamend" {
			return "", fmt.Errorf("WhatsApp disconnected while waiting for call link response")
		}
		if lc, ok := resp.GetOptionalChildByTag("link_create"); ok {
			if tok := strings.TrimSpace(lc.AttrGetter().String("token")); tok != "" {
				return fmt.Sprintf("WhatsApp %s call link: https://call.whatsapp.com/%s/%s", urlKind, urlKind, tok), nil
			}
		}
		if errCode := resp.AttrGetter().String("error"); errCode != "" {
			return "", fmt.Errorf("WhatsApp rejected call link creation (error=%s)", errCode)
		}
		return "", fmt.Errorf("call link token missing in WhatsApp response")
	case <-timer.C:
		return "", fmt.Errorf("timed out waiting for WhatsApp call link response")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// queryCallLink resolves an existing https://call.whatsapp.com/voice|video/<token> link.
func (m *Manager) queryCallLink(ctx context.Context, cli *whatsmeow.Client, rawLink string, videoHint bool) (string, error) {
	token := extractInviteCode(rawLink)
	if token == "" {
		return "", fmt.Errorf("invalid call link %q", rawLink)
	}
	media := "audio"
	if videoHint || strings.Contains(strings.ToLower(rawLink), "/video/") {
		media = "video"
	}
	reqID := cli.GenerateMessageID()
	respCh := cli.DangerousInternals().WaitResponse(reqID)

	node := waBinary.Node{
		Tag: "call",
		Attrs: waBinary.Attrs{
			"id": reqID,
			"to": types.NewJID("", "call"),
		},
		Content: []waBinary.Node{{
			Tag:   "link_query",
			Attrs: waBinary.Attrs{"token": token, "media": media},
		}},
	}
	if err := cli.DangerousInternals().SendNode(ctx, node); err != nil {
		cli.DangerousInternals().CancelResponse(reqID, respCh)
		return "", fmt.Errorf("query call link failed: %w", err)
	}
	// Deliberately omit CancelResponse on timeout/cancel (matching whatsmeow's sendIQ).
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case resp := <-respCh:
		if resp == nil {
			return "", fmt.Errorf("empty response querying call link")
		}
		if resp.Tag == "xmlstreamend" {
			return "", fmt.Errorf("WhatsApp disconnected while waiting for call link preview")
		}
		if errCode := resp.AttrGetter().String("error"); errCode != "" {
			return "", fmt.Errorf("call link invalid or expired (error=%s)", errCode)
		}
		var details []string
		for _, ch := range resp.GetChildren() {
			ag := ch.AttrGetter()
			if t := ag.String("token"); t != "" {
				details = append(details, "token="+t)
			}
			if m := ag.String("media"); m != "" {
				details = append(details, "media="+m)
			}
		}
		if len(details) == 0 {
			details = append(details, "token="+token, "media="+media, "status=valid")
		}
		return fmt.Sprintf("WhatsApp call link preview: %s", strings.Join(details, " | ")), nil
	case <-timer.C:
		return "", fmt.Errorf("timed out waiting for call link preview")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// --- Dual-Track Mixed 16 kHz PCM WAV Call Recorder ---

const maxWAVDataBytes = math.MaxUint32 - 36
const maxRecorderQueueFrames = 64

// dualTrackWAVRecorder runs a 60 ms ticker-driven mixer that captures peer incoming audio
// and outgoing local audio/TTS independently into bounded queues, writing a canonical
// 16 kHz 16-bit mono PCM WAV even when either side is muted or silent.
type dualTrackWAVRecorder struct {
	mu        sync.Mutex
	f         *os.File
	w         *bufio.Writer
	dataLen   uint64
	frames    atomic.Int64
	rxQueue   [][]float32
	txQueue   [][]float32
	scratch   []byte
	started   bool
	closed    bool
	interval  time.Duration
	done      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func newDualTrackWAVRecorder(path string) (*dualTrackWAVRecorder, error) {
	return newDualTrackWAVRecorderWithInterval(path, 60*time.Millisecond)
}

func newDualTrackWAVRecorderWithInterval(path string, interval time.Duration) (*dualTrackWAVRecorder, error) {
	if interval <= 0 {
		interval = 60 * time.Millisecond
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	r := &dualTrackWAVRecorder{
		f:        f,
		w:        bufio.NewWriterSize(f, 32*1024),
		interval: interval,
		done:     make(chan struct{}),
	}
	if err := r.writeHeader(0); err != nil {
		_ = f.Close()
		return nil, err
	}
	r.wg.Add(1)
	go r.mixLoop()
	return r, nil
}

func (r *dualTrackWAVRecorder) writeHeader(dataLen uint32) error {
	var h [44]byte
	copy(h[0:4], "RIFF")
	binary.LittleEndian.PutUint32(h[4:8], 36+dataLen)
	copy(h[8:12], "WAVE")
	copy(h[12:16], "fmt ")
	binary.LittleEndian.PutUint32(h[16:20], 16)
	binary.LittleEndian.PutUint16(h[20:22], 1) // PCM
	binary.LittleEndian.PutUint16(h[22:24], 1) // mono
	binary.LittleEndian.PutUint32(h[24:28], agentcaller.SampleRate)
	binary.LittleEndian.PutUint32(h[28:32], agentcaller.SampleRate*2)
	binary.LittleEndian.PutUint16(h[32:34], 2)
	binary.LittleEndian.PutUint16(h[34:36], 16)
	copy(h[36:40], "data")
	binary.LittleEndian.PutUint32(h[40:44], dataLen)
	_, err := r.w.Write(h[:])
	return err
}

func pushBoundedFrame(q *[][]float32, cp []float32) {
	s := *q
	if len(s) >= maxRecorderQueueFrames {
		copy(s, s[1:])
		s[len(s)-1] = cp
		*q = s
		return
	}
	*q = append(s, cp)
}

func popBoundedFrame(q *[][]float32) []float32 {
	s := *q
	if len(s) == 0 {
		return nil
	}
	fr := s[0]
	copy(s, s[1:])
	s[len(s)-1] = nil
	*q = s[:len(s)-1]
	return fr
}

// PushLocalFrame queues one outgoing 16 kHz frame for real-time dual-track mixing.
func (r *dualTrackWAVRecorder) PushLocalFrame(frame []float32) {
	if len(frame) == 0 {
		return
	}
	cp := make([]float32, len(frame))
	copy(cp, frame)
	r.mu.Lock()
	if !r.closed {
		r.started = true
		pushBoundedFrame(&r.txQueue, cp)
	}
	r.mu.Unlock()
}

// WriteFrame implements agentcaller.AudioSink, queuing peer audio for ticker-driven mixing.
func (r *dualTrackWAVRecorder) WriteFrame(peer []float32) error {
	if len(peer) == 0 {
		return nil
	}
	cp := make([]float32, len(peer))
	copy(cp, peer)
	r.mu.Lock()
	if !r.closed {
		r.started = true
		pushBoundedFrame(&r.rxQueue, cp)
	}
	r.mu.Unlock()
	return nil
}

func (r *dualTrackWAVRecorder) mixLoop() {
	defer r.wg.Done()
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.done:
			return
		case <-ticker.C:
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				return
			}
			if r.started {
				peer := popBoundedFrame(&r.rxQueue)
				local := popBoundedFrame(&r.txQueue)
				_ = r.writeMixedFrameLocked(peer, local)
			}
			r.mu.Unlock()
		}
	}
}

func (r *dualTrackWAVRecorder) writeMixedFrameLocked(peer, local []float32) error {
	samples := len(peer)
	if len(local) > samples {
		samples = len(local)
	}
	if samples == 0 {
		samples = agentcaller.FrameSamples
	}
	need := samples * 2
	if cap(r.scratch) < need {
		r.scratch = make([]byte, need)
	}
	buf := r.scratch[:need]
	for i := 0; i < samples; i++ {
		var s float32
		if i < len(peer) {
			s += peer[i]
		}
		if i < len(local) {
			s += local[i]
		}
		if s > 1.0 {
			s = 1.0
		} else if s < -1.0 {
			s = -1.0
		}
		v := int16(s * 32767.0)
		binary.LittleEndian.PutUint16(buf[i*2:], uint16(v))
	}
	n, err := r.w.Write(buf)
	r.dataLen += uint64(n)
	r.frames.Add(1)
	return err
}

func (r *dualTrackWAVRecorder) Frames() int64 { return r.frames.Load() }

// Close stops the mixer goroutine, drains queued rx/tx frames, flushes PCM, patches
// the RIFF/data header lengths in-place, and closes the WAV file.
func (r *dualTrackWAVRecorder) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		done := r.done
		r.mu.Unlock()

		close(done)
		r.wg.Wait()

		r.mu.Lock()
		defer r.mu.Unlock()
		for len(r.rxQueue) > 0 || len(r.txQueue) > 0 {
			_ = r.writeMixedFrameLocked(popBoundedFrame(&r.rxQueue), popBoundedFrame(&r.txQueue))
		}
		r.rxQueue = nil
		r.txQueue = nil
		flushErr := r.w.Flush()
		dataLen32 := uint32(r.dataLen)
		if r.dataLen > maxWAVDataBytes {
			dataLen32 = maxWAVDataBytes
		}
		if _, err := r.f.Seek(0, io.SeekStart); err == nil {
			r.w.Reset(r.f)
			_ = r.writeHeader(dataLen32)
			_ = r.w.Flush()
		}
		closeErr := r.f.Close()
		if flushErr != nil {
			r.closeErr = flushErr
		} else {
			r.closeErr = closeErr
		}
	})
	return r.closeErr
}

// recordingAudioSource wraps an outbound AudioSource so played frames are mirrored into
// the active dualTrackWAVRecorder and any temporary TTS WAV file is deleted on Close().
// A mutex serializes ReadFrame and Close because agentcaller.Player unlocks before calling ReadFrame.
type recordingAudioSource struct {
	mu          sync.Mutex
	inner       agentcaller.AudioSource
	state       *voipCallState
	cleanupPath string
	closed      bool
}

func (s *recordingAudioSource) ReadFrame() ([]float32, error) {
	s.mu.Lock()
	if s.closed || s.inner == nil {
		s.mu.Unlock()
		return nil, io.EOF
	}
	frame, err := s.inner.ReadFrame()
	st := s.state
	s.mu.Unlock()

	if err == nil && len(frame) > 0 && st != nil {
		st.mu.Lock()
		rec := st.audioRec
		st.mu.Unlock()
		if rec != nil {
			rec.PushLocalFrame(frame)
		}
	}
	return frame, err
}

func (s *recordingAudioSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if s.inner != nil {
		err = s.inner.Close()
	}
	if s.cleanupPath != "" {
		_ = os.Remove(s.cleanupPath)
	}
	return err
}

// countingVideoRecorder wraps agentcaller.AnnexBRecorder to track captured H.264 frames
// and actual monotonic video capture span (excluding pre-answer ringing or audio-only phases).
type countingVideoRecorder struct {
	mu           sync.Mutex
	inner        agentcaller.VideoSink
	origin       time.Time
	frames       atomic.Int64
	bytes        atomic.Int64
	firstFrameNS atomic.Int64
	lastFrameNS  atomic.Int64
	closed       bool
}

func newCountingVideoRecorder(path string) (*countingVideoRecorder, error) {
	inner, err := agentcaller.AnnexBRecorder(path)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(path, 0o600)
	return &countingVideoRecorder{inner: inner, origin: time.Now()}, nil
}

func (v *countingVideoRecorder) WriteVideo(au []byte) error {
	if len(au) == 0 {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	if err := v.inner.WriteVideo(au); err != nil {
		return err
	}
	relNS := time.Since(v.origin).Nanoseconds() + 1
	v.firstFrameNS.CompareAndSwap(0, relNS)
	v.lastFrameNS.Store(relNS)
	v.frames.Add(1)
	v.bytes.Add(int64(len(au)))
	return nil
}

func (v *countingVideoRecorder) Frames() int64 { return v.frames.Load() }

// SpanSeconds returns the monotonic elapsed seconds between the first and last captured video frame.
func (v *countingVideoRecorder) SpanSeconds() float64 {
	first := v.firstFrameNS.Load()
	last := v.lastFrameNS.Load()
	if first <= 0 || last <= first {
		return 0
	}
	return float64(last-first) / 1e9
}

func (v *countingVideoRecorder) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	err := v.inner.Close()
	v.mu.Unlock()
	return err
}

// muxCallAVToMP4 combines recorded H.264 Annex-B video + 16 kHz WAV audio into a playable MP4 using ffmpeg.
func muxCallAVToMP4(ctx context.Context, videoPath, audioPath, outMP4 string, fps float64) error {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return err
	}
	if fps <= 0 || fps > 60 {
		fps = 15
	}
	cmd := exec.CommandContext(ctx, ffmpegPath,
		"-y", "-loglevel", "error",
		"-r", fmt.Sprintf("%.2f", fps), "-f", "h264", "-i", videoPath,
		"-i", audioPath,
		"-c:v", "copy", "-c:a", "aac", "-b:a", "64k",
		outMP4,
	)
	if err := cmd.Run(); err != nil {
		_ = os.Remove(outMP4)
		return err
	}
	_ = os.Chmod(outMP4, 0o600)
	return nil
}

func transcodeAudioTo16kWAV(ctx context.Context, inPath, outDir string) (string, error) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return "", err
	}
	tf, err := os.CreateTemp(outDir, ".wac-play-*.wav")
	if err != nil {
		return "", err
	}
	outPath := tf.Name()
	_ = tf.Close()
	tCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tCtx, ffmpegPath,
		"-y", "-loglevel", "error",
		"-i", inPath, "-ac", "1", "-ar", "16000", "-f", "wav", outPath,
	)
	if err := cmd.Run(); err != nil {
		_ = os.Remove(outPath)
		return "", err
	}
	_ = os.Chmod(outPath, 0o600)
	return outPath, nil
}

// synthesizeSpeechTo16kWAV renders text to a 16 kHz mono WAV via WACONNECT_TTS_CMD,
// macOS `say`, Windows built-in `System.Speech`, or Linux `espeak-ng`/`espeak`
// (strictly via exec.Command argv + env vars, zero shell interpolation).
func synthesizeSpeechTo16kWAV(ctx context.Context, text, outDir string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", fmt.Errorf("speak text cannot be empty")
	}
	if len(text) > 2000 {
		return "", fmt.Errorf("speak text exceeds 2000 characters")
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return "", err
	}
	tf, err := os.CreateTemp(outDir, ".wac-tts-*.wav")
	if err != nil {
		return "", err
	}
	outPath := tf.Name()
	_ = tf.Close()
	_ = os.Chmod(outPath, 0o600)

	tCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if custom := strings.TrimSpace(os.Getenv("WACONNECT_TTS_CMD")); custom != "" {
		if !strings.Contains(custom, "{out}") || !strings.Contains(custom, "{text}") {
			_ = os.Remove(outPath)
			return "", fmt.Errorf("WACONNECT_TTS_CMD must contain both {out} and {text} placeholders")
		}
		argv := splitTTSArgs(custom)
		if len(argv) == 0 {
			_ = os.Remove(outPath)
			return "", fmt.Errorf("WACONNECT_TTS_CMD is empty")
		}
		repl := strings.NewReplacer("{out}", outPath, "{text}", text)
		for i, a := range argv {
			argv[i] = repl.Replace(a)
		}
		cmd := exec.CommandContext(tCtx, argv[0], argv[1:]...)
		if err := cmd.Run(); err != nil {
			_ = os.Remove(outPath)
			return "", fmt.Errorf("WACONNECT_TTS_CMD failed: %w", err)
		}
		return outPath, nil
	}

	if runtime.GOOS == "darwin" {
		if sayPath, err := exec.LookPath("say"); err == nil {
			cmd := exec.CommandContext(tCtx, sayPath, "-o", outPath, "--file-format=WAVE", "--data-format=LEI16@16000", "--", text)
			if err := cmd.Run(); err != nil {
				_ = os.Remove(outPath)
				return "", fmt.Errorf("macOS say TTS failed: %w", err)
			}
			return outPath, nil
		}
	}

	if runtime.GOOS == "windows" {
		for _, psBin := range []string{"powershell.exe", "powershell"} {
			if psPath, err := exec.LookPath(psBin); err == nil {
				cmd := buildWindowsTTSCommand(tCtx, psPath, outPath, text)
				if err := cmd.Run(); err != nil {
					_ = os.Remove(outPath)
					return "", fmt.Errorf("Windows System.Speech TTS failed: %w", err)
				}
				return outPath, nil
			}
		}
	}

	for _, bin := range []string{"espeak-ng", "espeak"} {
		if p, err := exec.LookPath(bin); err == nil {
			cmd := exec.CommandContext(tCtx, p, "-w", outPath, "--", text)
			if err := cmd.Run(); err != nil {
				_ = os.Remove(outPath)
				return "", fmt.Errorf("%s TTS failed: %w", bin, err)
			}
			return outPath, nil
		}
	}

	_ = os.Remove(outPath)
	return "", fmt.Errorf("no local TTS engine found (use macOS say, Windows built-in PowerShell System.Speech, Linux espeak-ng, or set WACONNECT_TTS_CMD)")
}

const windowsSystemSpeechScript = `
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Speech
$synth = New-Object System.Speech.Synthesis.SpeechSynthesizer
try {
  $fmt = New-Object System.Speech.AudioFormat.SpeechAudioFormatInfo(16000, [System.Speech.AudioFormat.AudioBitsPerSample]::Sixteen, [System.Speech.AudioFormat.AudioChannel]::Mono)
  $synth.SetOutputToWaveFile($env:WACONNECT_TTS_OUT, $fmt)
  $synth.Speak($env:WACONNECT_TTS_TEXT)
} finally {
  $synth.Dispose()
}
`

func buildWindowsTTSCommand(ctx context.Context, psPath, outPath, text string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, psPath, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", windowsSystemSpeechScript)
	cmd.Env = append(os.Environ(), "WACONNECT_TTS_OUT="+outPath, "WACONNECT_TTS_TEXT="+text)
	return cmd
}

func splitTTSArgs(s string) []string {
	var args []string
	var cur strings.Builder
	var quote rune
	inTok := false
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inTok = true
		case r == ' ' || r == '\t':
			if inTok {
				args = append(args, cur.String())
				cur.Reset()
				inTok = false
			}
		default:
			cur.WriteRune(r)
			inTok = true
		}
	}
	if inTok {
		args = append(args, cur.String())
	}
	return args
}

func formatCallRecordingDetail(r *db.CallRecording) string {
	var b strings.Builder
	label := r.ChatJID
	if r.ChatName != "" && r.ChatName != r.ChatJID {
		label = r.ChatName + " (" + r.ChatJID + ")"
	}
	fmt.Fprintf(&b, "Call %s [%s] | %s %s | %s | %ds", r.CallID, r.Status, r.Direction, r.MediaType, label, r.DurationSec)
	if r.StartedAt > 0 {
		fmt.Fprintf(&b, "\nStarted: %s", time.Unix(r.StartedAt, 0).Local().Format(time.RFC3339))
	}
	if r.AudioPath != "" {
		fmt.Fprintf(&b, "\nAudio WAV: %s", r.AudioPath)
	}
	if r.VideoPath != "" {
		fmt.Fprintf(&b, "\nVideo H.264: %s", r.VideoPath)
	}
	if r.MuxedPath != "" {
		fmt.Fprintf(&b, "\nMuxed MP4: %s", r.MuxedPath)
	}
	if strings.TrimSpace(r.Transcript) != "" {
		fmt.Fprintf(&b, "\nTranscript:\n<whatsapp_messages>\n%s\n</whatsapp_messages>", r.Transcript)
	}
	return b.String()
}
