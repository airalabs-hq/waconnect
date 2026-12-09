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
	mediaType string // voice | video
	startedAt time.Time
	blocked   bool
	call      *agentcaller.Call

	mu           sync.Mutex
	recording    bool
	audioPath    string
	videoPath    string
	muxedPath    string
	audioRec     *dualTrackWAVRecorder
	videoRec     *countingVideoRecorder
	player       *agentcaller.Player
	pendingSpeak string
	pendingFile  string
	ready        bool
	ended        bool
	endReason    string
	lastReaction string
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
		if st.call != nil && !st.isEnded() {
			_ = st.call.Hangup()
		}
		m.finalizeVoIPCall(st, "daemon_shutdown")
	}
}

func (st *voipCallState) isEnded() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ended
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

func (m *Manager) wireVoIPCallCallbacks(st *voipCallState) {
	call := st.call
	if call == nil {
		return
	}
	call.ConcealLosses(true)

	call.OnReady(func() {
		st.mu.Lock()
		st.ready = true
		pendingSpeak := st.pendingSpeak
		pendingFile := st.pendingFile
		st.pendingSpeak = ""
		st.pendingFile = ""
		alreadyRec := st.recording
		st.mu.Unlock()

		if !alreadyRec && !st.blocked && m.autoRecord.Load() {
			_ = m.startCallRecording(st, call.IsVideo() || st.mediaType == "video")
		}
		if pendingFile != "" {
			_ = m.playAudioFileIntoCall(st, pendingFile, false)
		} else if pendingSpeak != "" {
			_ = m.speakTextIntoCall(m.lifecycleCtx(), st, pendingSpeak)
		}
		if !st.blocked {
			m.EmitEvent(LiveEvent{
				Type:      "call_active",
				ChatJID:   st.chatJID,
				ChatName:  st.chatName,
				MessageID: "call_" + st.callID,
				MsgType:   "call",
				Body:      fmt.Sprintf("[%s %s call active (call_id:%s)]", st.direction, st.mediaType, st.callID),
				Timestamp: time.Now().Unix(),
			})
		}
	})

	call.OnVideoState(func(vs agentcaller.VideoState) {
		st.mu.Lock()
		if vs.Active || vs.Upgrade {
			st.mediaType = "video"
		}
		recOn := st.recording
		hasVidRec := st.videoRec != nil
		st.mu.Unlock()
		if (vs.Active || vs.Upgrade) && recOn && !hasVidRec && !st.blocked {
			_ = m.attachVideoRecorder(st)
		}
	})

	call.OnReaction(func(rx agentcaller.CallReaction) {
		st.mu.Lock()
		st.lastReaction = rx.Emoji
		st.mu.Unlock()
		if !st.blocked && rx.Emoji != "" {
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

func (m *Manager) startCallRecording(st *voipCallState, includeVideo bool) error {
	if st == nil || st.call == nil || st.blocked {
		return nil
	}
	recDir := m.recordingsDir()
	if err := os.MkdirAll(recDir, 0o700); err != nil {
		return fmt.Errorf("create recordings dir: %w", err)
	}
	baseName := fmt.Sprintf("call_%s_%d", safePathToken(st.callID, "voip"), st.startedAt.Unix())
	audioPath := filepath.Join(recDir, baseName+".wav")

	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return fmt.Errorf("call %s has already ended", st.callID)
	}
	if st.recording && st.audioRec != nil {
		needVid := includeVideo && st.videoRec == nil
		st.mu.Unlock()
		if needVid {
			return m.attachVideoRecorder(st)
		}
		return nil
	}
	audioRec, err := newDualTrackWAVRecorder(audioPath)
	if err != nil {
		st.mu.Unlock()
		return fmt.Errorf("start audio call recorder: %w", err)
	}
	st.audioRec = audioRec
	st.audioPath = audioPath
	st.recording = true
	st.mu.Unlock()

	st.call.Receive(audioRec)
	if includeVideo {
		_ = m.attachVideoRecorder(st)
	}

	if m.db != nil {
		_ = m.db.UpsertCallRecording(context.Background(), db.CallRecording{
			CallID:    st.callID,
			ChatJID:   st.chatJID,
			ChatName:  st.chatName,
			Direction: st.direction,
			MediaType: st.mediaType,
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
	if st == nil || st.call == nil || st.blocked {
		return nil
	}
	recDir := m.recordingsDir()
	if err := os.MkdirAll(recDir, 0o700); err != nil {
		return err
	}
	baseName := fmt.Sprintf("call_%s_%d", safePathToken(st.callID, "voip"), st.startedAt.Unix())
	videoPath := filepath.Join(recDir, baseName+".h264")

	st.mu.Lock()
	if st.ended || st.videoRec != nil {
		st.mu.Unlock()
		return nil
	}
	vr, err := newCountingVideoRecorder(videoPath)
	if err != nil {
		st.mu.Unlock()
		return err
	}
	st.videoRec = vr
	st.videoPath = videoPath
	st.mu.Unlock()

	st.call.ReceiveVideo(vr)
	return nil
}

func (m *Manager) stopCallRecording(st *voipCallState) (audioPath, videoPath, muxedPath string) {
	if st == nil {
		return "", "", ""
	}
	st.mu.Lock()
	audioRec := st.audioRec
	videoRec := st.videoRec
	audioPath = st.audioPath
	videoPath = st.videoPath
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
		audioFrames = audioRec.Frames()
		_ = audioRec.Close()
		if audioFrames == 0 && audioPath != "" {
			// Keep tiny header-only file only if explicitly started; otherwise keep path accurate.
			_ = os.Chmod(audioPath, 0o600)
		}
	}
	var videoFrames int64
	if videoRec != nil {
		videoFrames = videoRec.Frames()
		_ = videoRec.Close()
		if videoFrames == 0 && videoPath != "" {
			_ = os.Remove(videoPath)
			videoPath = ""
		}
	}
	if videoFrames > 0 && videoPath != "" && audioPath != "" {
		mp4Path := strings.TrimSuffix(audioPath, ".wav") + ".mp4"
		if err := muxCallAVToMP4(context.Background(), videoPath, audioPath, mp4Path); err == nil {
			muxedPath = mp4Path
			st.mu.Lock()
			st.muxedPath = mp4Path
			st.mu.Unlock()
		}
	}
	return audioPath, videoPath, muxedPath
}

func (m *Manager) finalizeVoIPCall(st *voipCallState, reason string) {
	if st == nil {
		return
	}
	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return
	}
	st.ended = true
	st.endReason = reason
	pl := st.player
	st.player = nil
	hadRec := st.recording || st.audioPath != ""
	st.mu.Unlock()

	if pl != nil {
		pl.Stop()
	}
	audioPath, videoPath, muxedPath := m.stopCallRecording(st)
	endedAt := time.Now()
	durSec := int(endedAt.Sub(st.startedAt).Seconds())
	if durSec < 0 {
		durSec = 0
	}

	if m.db != nil && !st.blocked && (hadRec || audioPath != "" || videoPath != "") {
		status := "ended"
		if reason == "rejected" {
			status = "rejected"
		}
		_ = m.db.UpsertCallRecording(context.Background(), db.CallRecording{
			CallID:      st.callID,
			ChatJID:     st.chatJID,
			ChatName:    st.chatName,
			Direction:   st.direction,
			MediaType:   st.mediaType,
			StartedAt:   st.startedAt.Unix(),
			EndedAt:     endedAt.Unix(),
			DurationSec: durSec,
			AudioPath:   audioPath,
			VideoPath:   videoPath,
			MuxedPath:   muxedPath,
			Status:      status,
		})
	}
	if !st.blocked {
		body := fmt.Sprintf("[Ended %s %s call (%ds, reason:%s, call_id:%s)]", st.direction, st.mediaType, durSec, firstNonEmpty(reason, "hangup"), st.callID)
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
	defer m.voipMu.Unlock()
	if callID = strings.TrimSpace(callID); callID != "" {
		st, ok := m.voipCalls[callID]
		if !ok || st.blocked {
			return nil, fmt.Errorf("no active call matched call_id %q", callID)
		}
		return st, nil
	}
	var best *voipCallState
	for _, st := range m.voipCalls {
		if st.blocked || st.isEnded() {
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
		var active []*voipCallState
		for _, st := range m.voipCalls {
			if !st.blocked && !st.isEnded() {
				active = append(active, st)
			}
		}
		m.voipMu.Unlock()
		var b strings.Builder
		fmt.Fprintf(&b, "VoIP calls active: %d | auto_record=%v", len(active), m.autoRecord.Load())
		for _, st := range active {
			st.mu.Lock()
			rec := st.recording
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
				st.callID, st.direction, st.mediaType, phase, dur, m.displayJIDLabel(st.chatJID), vidInfo, statsStr)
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
		target, err := parseTargetJID(m.db.ResolveLID(req.ChatJID))
		if err != nil {
			return "", err
		}
		canonical := target.ToNonAD().String()
		if err := m.checkNotBlocked(req.ChatJID, canonical); err != nil {
			return "", err
		}
		if target.Server == types.GroupServer || target.Server == types.NewsletterServer {
			return "", fmt.Errorf("native VoIP calling supports 1:1 contacts only (for group calls, create a shareable link with wa_call(action='link', video=%v))", req.Video)
		}
		// Validate optional playback file upfront BEFORE dialing!
		var validatedFile string
		if fp := strings.TrimSpace(req.FilePath); fp != "" {
			_, realFP, sErr := m.safeReadUploadFile(fp, maxUploadBytes)
			if sErr != nil {
				return "", sErr
			}
			validatedFile = realFP
		}
		call, err := vc.CallWithOptions(ctx, canonical, agentcaller.CallOptions{Video: req.Video})
		if err != nil {
			return "", fmt.Errorf("place WhatsApp call failed: %w", err)
		}
		mediaType := "voice"
		if req.Video {
			mediaType = "video"
		}
		st := &voipCallState{
			callID:       call.ID(),
			chatJID:      canonical,
			chatName:     m.db.ChatName(canonical),
			direction:    "outbound",
			mediaType:    mediaType,
			startedAt:    time.Now(),
			call:         call,
			pendingSpeak: strings.TrimSpace(req.Speak),
			pendingFile:  validatedFile,
		}
		m.registerVoIPCall(st)
		m.wireVoIPCallCallbacks(st)

		shouldRecord := true
		if req.Record != nil {
			shouldRecord = *req.Record
		}
		recNote := "recording=off"
		if shouldRecord {
			if rErr := m.startCallRecording(st, req.Video); rErr != nil {
				recNote = fmt.Sprintf("recording_error=%v", rErr)
			} else {
				recNote = fmt.Sprintf("recording -> %s", st.audioPath)
				if vp := st.getVideoPath(); vp != "" {
					recNote += " (+video: " + vp + ")"
				}
			}
		}
		return fmt.Sprintf("Dialing %s (%s call, call_id:%s) | %s", m.displayJIDLabel(canonical), mediaType, call.ID(), recNote), nil

	case "answer":
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), true)
		if err != nil {
			return "", err
		}
		if err := m.checkNotBlocked(st.chatJID); err != nil {
			return "", fmt.Errorf("no active call found")
		}
		if fp := strings.TrimSpace(req.FilePath); fp != "" {
			_, realFP, sErr := m.safeReadUploadFile(fp, maxUploadBytes)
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
		recNote := "recording=off"
		if shouldRecord {
			if rErr := m.startCallRecording(st, st.mediaType == "video" || st.call.IsVideo()); rErr != nil {
				recNote = fmt.Sprintf("recording_error=%v", rErr)
			} else {
				recNote = fmt.Sprintf("recording -> %s", st.audioPath)
			}
		}
		if err := st.call.Answer(); err != nil {
			return "", fmt.Errorf("answer call %s failed: %w", st.callID, err)
		}
		return fmt.Sprintf("Answered %s call %s from %s | %s", st.mediaType, st.callID, m.displayJIDLabel(st.chatJID), recNote), nil

	case "reject":
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), true)
		if err == nil && st != nil && st.call != nil {
			if err := st.call.Reject(); err != nil {
				return "", fmt.Errorf("reject call %s failed: %w", st.callID, err)
			}
			m.finalizeVoIPCall(st, "rejected")
			return fmt.Sprintf("Rejected incoming call %s from %s", st.callID, m.displayJIDLabel(st.chatJID)), nil
		}
		// Fallback to legacy whatsmeow RejectCall for group/non-agentcaller offers.
		return m.ManageChat(ctx, ManageChatReq{Action: "call_reject", ChatJID: req.ChatJID, CallID: req.CallID})

	case "hangup":
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), false)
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
		st, fErr := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), false)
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
			if err := m.startCallRecording(st, req.Video || st.mediaType == "video" || st.call.IsVideo()); err != nil {
				return "", err
			}
			notes = append(notes, fmt.Sprintf("recording call %s -> %s", st.callID, st.audioPath))
		} else {
			ap, vp, mp := m.stopCallRecording(st)
			saved := firstNonEmpty(mp, ap, vp, "(none)")
			notes = append(notes, fmt.Sprintf("stopped recording call %s (saved: %s)", st.callID, saved))
		}
		return strings.Join(notes, " | "), nil

	case "play":
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), false)
		if err != nil {
			return "", err
		}
		fp := strings.TrimSpace(req.FilePath)
		sp := strings.TrimSpace(req.Speak)
		if fp == "" && sp == "" {
			return "", fmt.Errorf("file_path (.wav/.mp3/.ogg/.opus) or speak text is required for action='play'")
		}
		if fp != "" {
			_, realFP, sErr := m.safeReadUploadFile(fp, maxUploadBytes)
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
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), false)
		if err != nil {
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
		st, err := m.findVoIPCall(req.CallID, m.db.ResolveLID(req.ChatJID), false)
		if err != nil {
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
	if st.player != nil {
		st.player.Stop()
	}
	st.player = st.call.Play(wrapped)
	st.mu.Unlock()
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
	defer cli.DangerousInternals().CancelResponse(reqID, respCh)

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
		return "", fmt.Errorf("create call link failed: %w", err)
	}

	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case resp := <-respCh:
		if resp == nil {
			return "", fmt.Errorf("empty response creating call link")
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
	defer cli.DangerousInternals().CancelResponse(reqID, respCh)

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
		return "", fmt.Errorf("query call link failed: %w", err)
	}
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case resp := <-respCh:
		if resp == nil {
			return "", fmt.Errorf("empty response querying call link")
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

// dualTrackWAVRecorder captures peer incoming audio mixed smoothly with any outgoing
// local audio/TTS played into the call, writing a canonical 16 kHz 16-bit mono PCM WAV.
type dualTrackWAVRecorder struct {
	mu       sync.Mutex
	f        *os.File
	w        *bufio.Writer
	dataLen  uint64
	frames   atomic.Int64
	txQueue  [][]float32
	scratch  []byte
	closed   bool
}

func newDualTrackWAVRecorder(path string) (*dualTrackWAVRecorder, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	r := &dualTrackWAVRecorder{f: f, w: bufio.NewWriterSize(f, 32*1024)}
	if err := r.writeHeader(0); err != nil {
		_ = f.Close()
		return nil, err
	}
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

// PushLocalFrame queues one outgoing 16 kHz frame so WriteFrame mixes both sides of the call.
func (r *dualTrackWAVRecorder) PushLocalFrame(frame []float32) {
	if len(frame) == 0 {
		return
	}
	cp := make([]float32, len(frame))
	copy(cp, frame)
	r.mu.Lock()
	if !r.closed {
		if len(r.txQueue) >= 64 {
			r.txQueue = r.txQueue[1:]
		}
		r.txQueue = append(r.txQueue, cp)
	}
	r.mu.Unlock()
}

// WriteFrame implements agentcaller.AudioSink, mixing peer + local audio into 16-bit PCM.
func (r *dualTrackWAVRecorder) WriteFrame(peer []float32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || len(peer) == 0 {
		return nil
	}
	var local []float32
	if len(r.txQueue) > 0 {
		local = r.txQueue[0]
		r.txQueue = r.txQueue[1:]
	}
	need := len(peer) * 2
	if cap(r.scratch) < need {
		r.scratch = make([]byte, need)
	}
	buf := r.scratch[:need]
	for i, s := range peer {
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

// Close flushes buffered PCM, patches the RIFF/data lengths in-place, and closes the file.
func (r *dualTrackWAVRecorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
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
		return flushErr
	}
	return closeErr
}

// recordingAudioSource wraps an outbound AudioSource so played frames are mirrored into
// the active dualTrackWAVRecorder and any temporary TTS WAV file is deleted on Close().
type recordingAudioSource struct {
	inner       agentcaller.AudioSource
	state       *voipCallState
	cleanupPath string
	closedOnce  sync.Once
}

func (s *recordingAudioSource) ReadFrame() ([]float32, error) {
	frame, err := s.inner.ReadFrame()
	if err == nil && len(frame) > 0 && s.state != nil {
		s.state.mu.Lock()
		rec := s.state.audioRec
		s.state.mu.Unlock()
		if rec != nil {
			rec.PushLocalFrame(frame)
		}
	}
	return frame, err
}

func (s *recordingAudioSource) Close() error {
	var err error
	s.closedOnce.Do(func() {
		if s.inner != nil {
			err = s.inner.Close()
		}
		if s.cleanupPath != "" {
			_ = os.Remove(s.cleanupPath)
		}
	})
	return err
}

// countingVideoRecorder wraps agentcaller.AnnexBRecorder to track captured H.264 frames.
type countingVideoRecorder struct {
	inner  agentcaller.VideoSink
	frames atomic.Int64
	bytes  atomic.Int64
	once   sync.Once
}

func newCountingVideoRecorder(path string) (*countingVideoRecorder, error) {
	inner, err := agentcaller.AnnexBRecorder(path)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(path, 0o600)
	return &countingVideoRecorder{inner: inner}, nil
}

func (v *countingVideoRecorder) WriteVideo(au []byte) error {
	if len(au) > 0 {
		v.frames.Add(1)
		v.bytes.Add(int64(len(au)))
	}
	return v.inner.WriteVideo(au)
}

func (v *countingVideoRecorder) Frames() int64 { return v.frames.Load() }

func (v *countingVideoRecorder) Close() error {
	var err error
	v.once.Do(func() {
		err = v.inner.Close()
	})
	return err
}

// muxCallAVToMP4 combines recorded H.264 Annex-B video + 16 kHz WAV audio into a playable MP4 using ffmpeg.
func muxCallAVToMP4(ctx context.Context, videoPath, audioPath, outMP4 string) error {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return err
	}
	mCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(mCtx, ffmpegPath,
		"-y", "-loglevel", "error",
		"-r", "15", "-f", "h264", "-i", videoPath,
		"-i", audioPath,
		"-c:v", "copy", "-c:a", "aac", "-b:a", "64k", "-shortest",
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
// macOS `say`, or Linux `espeak-ng`/`espeak` (strictly via exec.Command argv, zero shell).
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
		argv := splitTTSArgs(custom)
		if len(argv) == 0 {
			_ = os.Remove(outPath)
			return "", fmt.Errorf("WACONNECT_TTS_CMD is empty")
		}
		for i, a := range argv {
			a = strings.ReplaceAll(a, "{out}", outPath)
			a = strings.ReplaceAll(a, "{text}", text)
			argv[i] = a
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
	return "", fmt.Errorf("no local TTS engine found (install espeak-ng on Linux, use macOS built-in say, or set WACONNECT_TTS_CMD)")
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
