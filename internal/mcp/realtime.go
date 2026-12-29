package mcp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

func newScheduleID() string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return "sched_" + hex.EncodeToString(buf[:])
}

func newAutoReplyID() string {
	var buf [5]byte
	_, _ = rand.Read(buf[:])
	return "ar_" + hex.EncodeToString(buf[:])
}

func newDeliveryID() string {
	var buf [12]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

type autoReplyEntry struct {
	lastAt    time.Time
	expiresAt time.Time
}

func (s *Service) webhookSigningKey() []byte {
	s.mu.Lock()
	sec := s.webhookSecret
	s.mu.Unlock()
	if sec != "" {
		return []byte(sec)
	}
	sum := sha256.Sum256([]byte("waconnect-webhook-v1:" + s.tokens.Full))
	return sum[:]
}

// SetAutoTranscribe toggles opt-in background transcription of incoming voice notes.
func (s *Service) SetAutoTranscribe(enabled bool) {
	s.mu.Lock()
	s.autoTranscribe = enabled
	s.mu.Unlock()
}

func (s *Service) isAutoTranscribeEnabled() bool {
	s.mu.Lock()
	en := s.autoTranscribe
	s.mu.Unlock()
	if en {
		return true
	}
	v := strings.ToLower(strings.TrimSpace(os.Getenv("WACONNECT_AUTO_TRANSCRIBE")))
	return v == "1" || v == "true" || v == "yes"
}

// StartBackgroundWorkers launches the scheduled-message dispatcher, local auto-reply
// worker, optional background voice-note transcriber, and optional HMAC-signed webhook worker.
func (s *Service) StartBackgroundWorkers(ctx context.Context, webhookURL string) {
	go s.runSchedulerLoop(ctx)
	go s.runAutoReplyLoop(ctx)
	if s.isAutoTranscribeEnabled() {
		go s.runAutoTranscribeLoop(ctx)
	}
	if wh := strings.TrimSpace(webhookURL); wh != "" {
		go s.runWebhookLoop(ctx, wh)
	}
}

// ProcessAutoTranscribeEvent downloads and locally transcribes an incoming voice_note/audio
// message and persists the transcript into SQLite/FTS5. Respects the privacy firewall.
func (s *Service) ProcessAutoTranscribeEvent(ctx context.Context, ev wa.LiveEvent) bool {
	if s.db == nil || s.ctrl == nil {
		return false
	}
	if ev.Type != "message" || ev.FromMe || strings.TrimSpace(ev.ChatJID) == "" || strings.TrimSpace(ev.MessageID) == "" {
		return false
	}
	if ev.MsgType != "voice_note" && ev.MsgType != "audio" {
		return false
	}
	if s.db.IsBlocked(ev.ChatJID) || (ev.SenderJID != "" && s.db.IsExplicitlyBlocked(ev.SenderJID)) {
		return false
	}
	msg, err := s.db.GetMessage(ctx, ev.ChatJID, ev.MessageID)
	if err != nil || msg == nil || strings.TrimSpace(msg.Transcript) != "" {
		return false
	}
	if msg.MediaDirectPath == "" || len(msg.MediaKey) == 0 {
		return false
	}
	tCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	savedPath, _, err := s.ctrl.DownloadMedia(tCtx, *msg, s.downloadsDir())
	if err != nil || savedPath == "" {
		return false
	}
	txPrompt := buildTranscriptionPrompt(tCtx, s.db, msg.ChatJID)
	tx, err := transcribeAudioLocalWithPrompt(tCtx, savedPath, txPrompt)
	if err != nil || strings.TrimSpace(tx) == "" {
		return false
	}
	_ = s.db.UpdateMessageTranscript(ctx, msg.ChatJID, msg.ID, tx)
	return true
}

func (s *Service) runAutoTranscribeLoop(ctx context.Context) {
	es, ok := s.ctrl.(wa.EventSource)
	if !ok {
		return
	}
	ch, unsub := es.SubscribeEvents()
	defer unsub()
	queue := make(chan wa.LiveEvent, 32)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-queue:
				s.ProcessAutoTranscribeEvent(ctx, ev)
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			if ev.Type == "message" && !ev.FromMe && (ev.MsgType == "voice_note" || ev.MsgType == "audio") {
				select {
				case queue <- ev:
				default:
				}
			}
		}
	}
}

// ProcessAutoReplyEvent evaluates enabled local auto-reply rules against one live incoming event.
// Enforces loop prevention (never replies to self, statuses, channels, or blocked chats),
// per-rule/per-chat cooldowns, and global send rate limits. Exported for deterministic tests.
func (s *Service) ProcessAutoReplyEvent(ctx context.Context, ev wa.LiveEvent, now time.Time) bool {
	if s.db == nil || s.ctrl == nil {
		return false
	}
	if ev.Type != "message" || ev.FromMe || strings.TrimSpace(ev.ChatJID) == "" {
		return false
	}
	if ev.ChatJID == "status@broadcast" || strings.HasSuffix(ev.ChatJID, "@newsletter") {
		return false
	}
	if s.db.IsSendBlocked(ev.ChatJID) || (ev.SenderJID != "" && s.db.IsExplicitlyBlocked(ev.SenderJID)) {
		return false
	}
	rules, err := s.db.ListAutoReplyRules(ctx, true)
	if err != nil || len(rules) == 0 {
		return false
	}
	isGroup := strings.HasSuffix(ev.ChatJID, "@g.us")
	bodyLow := strings.ToLower(ev.Body)
	es, _ := s.ctrl.(wa.EventSource)

	for _, rule := range rules {
		if rule.ChatJID != "" {
			if rule.ChatJID != ev.ChatJID {
				continue
			}
		} else if rule.DMOnly && isGroup {
			continue
		}
		if mt := strings.ToLower(strings.TrimSpace(rule.MatchText)); mt != "" && !strings.Contains(bodyLow, mt) {
			continue
		}
		cd := time.Duration(rule.CooldownSec) * time.Second
		if cd < 30*time.Second {
			cd = 30 * time.Second
		}
		key := rule.ID + "|" + ev.ChatJID
		s.arMu.Lock()
		if s.autoReplyLast == nil {
			s.autoReplyLast = make(map[string]autoReplyEntry)
		}
		entry, seen := s.autoReplyLast[key]
		s.arMu.Unlock()
		if seen && now.Sub(entry.lastAt) < cd {
			continue
		}
		rollback, rErr := s.reserveSendSlot()
		if rErr != nil {
			return false
		}
		sentID, sendErr := s.ctrl.SendText(ctx, ev.ChatJID, rule.ReplyBody, ev.MessageID, nil)
		if sendErr != nil {
			rollback()
			return false
		}
		s.arMu.Lock()
		s.autoReplyLast[key] = autoReplyEntry{lastAt: now, expiresAt: now.Add(cd)}
		if len(s.autoReplyLast) > 512 {
			for k, v := range s.autoReplyLast {
				if !now.Before(v.expiresAt) {
					delete(s.autoReplyLast, k)
				}
			}
		}
		s.arMu.Unlock()
		if es != nil {
			es.EmitEvent(wa.LiveEvent{
				Type: "auto_reply_sent", ChatJID: ev.ChatJID, ChatName: ev.ChatName, FromMe: true,
				MessageID: sentID, Body: rule.ReplyBody, Timestamp: now.Unix(),
			})
		}
		return true
	}
	return false
}

func (s *Service) runAutoReplyLoop(ctx context.Context) {
	es, ok := s.ctrl.(wa.EventSource)
	if !ok {
		return
	}
	ch, unsub := es.SubscribeEvents()
	defer unsub()
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			s.ProcessAutoReplyEvent(ctx, ev, time.Now())
		}
	}
}

// ProcessDueSchedules runs one pass of scheduled message dispatch (exported for deterministic tests).
func (s *Service) ProcessDueSchedules(ctx context.Context, now time.Time) int {
	if s.db == nil {
		return 0
	}
	due, err := s.db.DueScheduledMessages(ctx, now.Unix())
	if err != nil || len(due) == 0 {
		return 0
	}
	dispatched := 0
	es, _ := s.ctrl.(wa.EventSource)
	for _, job := range due {
		if s.db.IsSendBlocked(job.ChatJID) {
			_ = s.db.UpdateScheduledMessageStatus(ctx, job.ID, "failed", "", "chat is blocked by privacy firewall")
			if es != nil {
				es.EmitEvent(wa.LiveEvent{Type: "scheduled_failed", ChatJID: job.ChatJID, MessageID: job.ID, Body: "blocked by privacy firewall", Timestamp: now.Unix()})
			}
			continue
		}
		rollback, rErr := s.reserveSendSlot()
		if rErr != nil {
			// Rate limit active; defer remaining due jobs to the next tick.
			break
		}
		var sentID string
		var sendErr error
		if strings.TrimSpace(job.FilePath) != "" {
			sentID, sendErr = s.ctrl.SendMedia(ctx, job.ChatJID, job.FilePath, firstNonEmpty(job.Caption, job.Body), job.MediaType, job.ReplyToID, false, nil)
		} else {
			sentID, sendErr = s.ctrl.SendText(ctx, job.ChatJID, job.Body, job.ReplyToID, nil)
		}
		if sendErr != nil {
			rollback()
			_ = s.db.UpdateScheduledMessageStatus(ctx, job.ID, "failed", "", sendErr.Error())
			if es != nil {
				es.EmitEvent(wa.LiveEvent{Type: "scheduled_failed", ChatJID: job.ChatJID, MessageID: job.ID, Body: sendErr.Error(), Timestamp: now.Unix()})
			}
			continue
		}
		dispatched++
		_ = s.db.UpdateScheduledMessageStatus(ctx, job.ID, "sent", sentID, "")
		if es != nil {
			es.EmitEvent(wa.LiveEvent{
				Type: "scheduled_sent", ChatJID: job.ChatJID, ChatName: job.ChatName, FromMe: true,
				MessageID: sentID, Body: firstNonEmpty(job.Body, job.Caption, job.FilePath), Timestamp: now.Unix(),
			})
		}
	}
	return dispatched
}

func (s *Service) runSchedulerLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.ProcessDueSchedules(ctx, now)
		}
	}
}

func (s *Service) runWebhookLoop(ctx context.Context, webhookURL string) {
	es, ok := s.ctrl.(wa.EventSource)
	if !ok {
		return
	}
	ch, unsub := es.SubscribeEvents()
	defer unsub()

	client := &http.Client{Timeout: 5 * time.Second}
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ch:
			if s.db != nil && ((ev.ChatJID != "" && s.db.IsBlocked(ev.ChatJID)) || (ev.SenderJID != "" && s.db.IsExplicitlyBlocked(ev.SenderJID))) {
				continue
			}
			ev.Body = db.RedactOTP(ev.Body)
			payload, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			ts := strconv.FormatInt(time.Now().Unix(), 10)
			delivery := newDeliveryID()
			mac := hmac.New(sha256.New, s.webhookSigningKey())
			_, _ = mac.Write([]byte(ts))
			_, _ = mac.Write([]byte("."))
			_, _ = mac.Write([]byte(delivery))
			_, _ = mac.Write([]byte("."))
			_, _ = mac.Write(payload)
			sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

			backoffs := []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond}
			for attempt := 0; attempt < 3; attempt++ {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(payload))
				if err != nil {
					break
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-WAConnect-Event", ev.Type)
				req.Header.Set("X-WAConnect-Timestamp", ts)
				req.Header.Set("X-WAConnect-Delivery", delivery)
				req.Header.Set("X-WAConnect-Signature", sig)
				resp, err := client.Do(req)
				if err == nil {
					_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
					_ = resp.Body.Close()
					if resp.StatusCode < 500 {
						break
					}
				}
				if attempt >= len(backoffs) {
					break
				}
				retryTimer := time.NewTimer(backoffs[attempt])
				select {
				case <-ctx.Done():
					retryTimer.Stop()
					return
				case <-retryTimer.C:
				}
			}
		}
	}
}

// handleEvents serves the authenticated real-time Server-Sent Events (SSE) stream at GET /events.
func (s *Service) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeHTTPErr(w, http.StatusMethodNotAllowed, "GET required for /events SSE stream")
		return
	}
	tok := extractBearer(r)
	if tok == "" {
		writeHTTPErr(w, http.StatusUnauthorized, "missing Authorization: Bearer <token>")
		return
	}
	if subtle.ConstantTimeCompare([]byte(tok), []byte(s.tokens.Full)) != 1 &&
		subtle.ConstantTimeCompare([]byte(tok), []byte(s.tokens.ReadOnly)) != 1 {
		writeHTTPErr(w, http.StatusUnauthorized, "invalid token")
		return
	}
	es, ok := s.ctrl.(wa.EventSource)
	if !ok {
		writeHTTPErr(w, http.StatusServiceUnavailable, "live event stream unavailable")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeHTTPErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	// Clear server WriteTimeout for long-lived SSE stream.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "event: ready\ndata: {\"ok\":true,\"version\":%q}\n\n", Version)
	flusher.Flush()

	ch, unsub := es.SubscribeEvents()
	defer unsub()

	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case ev := <-ch:
			if s.db != nil && ((ev.ChatJID != "" && s.db.IsBlocked(ev.ChatJID)) || (ev.SenderJID != "" && s.db.IsExplicitlyBlocked(ev.SenderJID))) {
				continue
			}
			ev.Body = db.RedactOTP(ev.Body)
			raw, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", firstNonEmpty(ev.Type, "event"), raw)
			flusher.Flush()
		}
	}
}
