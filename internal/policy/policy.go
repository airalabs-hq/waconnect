package policy

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/airalabs-hq/waconnect/internal/store"
)

// Engine enforces per-agent scopes, chat allow/blocklists, OTP scrubbing, and outbound rate limits.
type Engine struct {
	st *store.Store

	mu          sync.Mutex
	sendsByAg   map[string][]time.Time
	lastSendAll time.Time
}

func New(st *store.Store) *Engine {
	return &Engine{
		st:        st,
		sendsByAg: make(map[string][]time.Time),
	}
}

func (e *Engine) CanManage(ag *store.Agent) bool {
	if ag == nil {
		return false
	}
	return ag.Mode == store.AgentModeReadSend
}

func (e *Engine) CanDirectSend(ag *store.Agent) bool {
	if ag == nil {
		return false
	}
	return ag.Mode == store.AgentModeReadSend
}

// CanAccessChat verifies both global blocked status and per-agent allowlist/blocklist.
func (e *Engine) CanAccessChat(ctx context.Context, ag *store.Agent, chatJID string) error {
	if ag == nil {
		return fmt.Errorf("unauthenticated agent")
	}
	resolved := e.st.ResolveLID(ctx, chatJID)
	if ch, err := e.st.GetChat(ctx, resolved); err == nil && ch != nil && ch.Blocked {
		return fmt.Errorf("chat %s is globally blocked by privacy firewall", resolved)
	}

	// Per-agent blocklist check
	for _, b := range ag.Blocklist {
		if matchesJID(b, resolved) || matchesJID(b, chatJID) {
			return fmt.Errorf("chat %s is blocked for agent %s", resolved, ag.Name)
		}
	}

	// Per-agent allowlist check (if non-empty, only allowlisted chats are visible)
	if len(ag.Allowlist) > 0 {
		allowed := false
		for _, a := range ag.Allowlist {
			if matchesJID(a, resolved) || matchesJID(a, chatJID) {
				allowed = true
				break
			}
		}
		if !allowed {
			return fmt.Errorf("chat %s is not in allowlist for agent %s", resolved, ag.Name)
		}
	}
	return nil
}

func (e *Engine) FilterChats(ctx context.Context, ag *store.Agent, chats []store.Chat) []store.Chat {
	out := make([]store.Chat, 0, len(chats))
	for _, c := range chats {
		if c.Blocked {
			continue
		}
		if err := e.CanAccessChat(ctx, ag, c.JID); err != nil {
			continue
		}
		if ag.RedactOTP {
			c.LastMessageText = RedactSensitiveText(c.LastMessageText)
		}
		out = append(out, c)
	}
	return out
}

func (e *Engine) FilterMessages(ctx context.Context, ag *store.Agent, msgs []store.Message) []store.Message {
	out := make([]store.Message, 0, len(msgs))
	for _, m := range msgs {
		if err := e.CanAccessChat(ctx, ag, m.ChatJID); err != nil {
			continue
		}
		if ag.RedactOTP {
			m.Body = RedactSensitiveText(m.Body)
			m.MediaCaption = RedactSensitiveText(m.MediaCaption)
			m.Transcript = RedactSensitiveText(m.Transcript)
		}
		out = append(out, m)
	}
	return out
}

// CheckDirectSendRate enforces per-agent hourly send limits and minimum anti-spam pacing.
func (e *Engine) CheckDirectSendRate(ag *store.Agent) error {
	if !e.CanDirectSend(ag) {
		return fmt.Errorf("agent %q is in %s mode and cannot send messages", ag.Name, ag.Mode)
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	now := time.Now()
	if !e.lastSendAll.IsZero() && now.Sub(e.lastSendAll) < 2*time.Second {
		return fmt.Errorf("rate limited: wait at least 2 seconds between WhatsApp sends")
	}

	cutoff := now.Add(-1 * time.Hour)
	prev := e.sendsByAg[ag.ID]
	kept := prev[:0]
	for _, ts := range prev {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	limit := ag.MaxSendsPerHour
	if limit <= 0 {
		limit = 15
	}
	if len(kept) >= limit {
		e.sendsByAg[ag.ID] = kept
		return fmt.Errorf("agent %q reached its hourly send cap (%d/hr)", ag.Name, limit)
	}
	kept = append(kept, now)
	e.sendsByAg[ag.ID] = kept
	e.lastSendAll = now
	return nil
}

func matchesJID(pattern, target string) bool {
	p := strings.TrimSpace(strings.ToLower(pattern))
	t := strings.TrimSpace(strings.ToLower(target))
	if p == "" || t == "" {
		return false
	}
	if p == t {
		return true
	}
	// Match bare phone number against phone@s.whatsapp.net
	if strings.HasPrefix(t, p+"@") {
		return true
	}
	return false
}

var (
	otpKeywordRe = regexp.MustCompile(`(?i)\b(otp|one[- ]time|verification|verify|passcode|login code|security code|auth(?:entication)? code|2fa|cvv|mpin|pin code)\b`)
	otpDigitsRe  = regexp.MustCompile(`\b(?:[A-Za-z]{1,2}-)?\d{4,8}\b`)
)

// RedactSensitiveText scrubs OTPs, 2FA codes, and auth pins before returning text to an LLM.
func RedactSensitiveText(s string) string {
	if s == "" || !otpKeywordRe.MatchString(s) {
		return s
	}
	return otpDigitsRe.ReplaceAllString(s, "[REDACTED_OTP]")
}
