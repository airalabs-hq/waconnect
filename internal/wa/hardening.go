package wa

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/airalabs-hq/waconnect/internal/db"
)

const (
	presenceKeepaliveInterval = 12 * time.Hour
	presencePulseHold         = 2 * time.Second
	appStateRepairTimeout     = 30 * time.Second

	maxAutoReconnectErrors    = 15 // caps whatsmeow's linear AutoReconnectErrors*2s delay at 30s
	reconnectWatchdogInterval = 30 * time.Second
	reconnectGracePeriod      = 45 * time.Second
	sleepWakeJumpThreshold    = 90 * time.Second
	sleepProbeTimeout         = 5 * time.Second
)

// reconnectClient abstracts whatsmeow.Client connection health methods for unit testing.
type reconnectClient interface {
	IsConnected() bool
	Connect() error
	ResetConnection()
	SendPresence(ctx context.Context, state types.Presence) error
}

type reconnectAction int

const (
	reconnectActionNone reconnectAction = iota
	reconnectActionProbeOK
	reconnectActionReset
	reconnectActionConnect
)

// isTerminalWAState reports whether the manager is in a state that must NOT be
// auto-reconnected (either waiting for user action or blocked by WhatsApp server policy).
func isTerminalWAState(state string, failReason events.ConnectFailureReason) bool {
	switch state {
	case "client_outdated", "stream_replaced", "temp_banned", "logged_out", "pairing":
		return true
	case "connect_failed":
		if failReason == 0 {
			return false
		}
		if failReason.IsLoggedOut() {
			return true
		}
		switch failReason {
		case events.ConnectFailureClientOutdated,
			events.ConnectFailureTempBanned,
			events.ConnectFailureBadUserAgent,
			events.ConnectFailureCATExpired,
			events.ConnectFailureCATInvalid:
			return true
		}
		return false
	default:
		return false
	}
}

// makeAutoReconnectHook caps whatsmeow's unbounded linear retry delay at 30s and
// immediately stops auto-reconnect loops when closed or in a terminal non-retryable state.
func (m *Manager) makeAutoReconnectHook(cli *whatsmeow.Client) func(error) bool {
	return func(err error) bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.closed || m.client != cli || isTerminalWAState(m.state, m.connectFailReason) {
			return false
		}
		if cli.AutoReconnectErrors > maxAutoReconnectErrors {
			cli.AutoReconnectErrors = maxAutoReconnectErrors
		}
		if m.state == "connected" || m.state == "connecting" || m.state == "error" {
			m.state = "disconnected"
		}
		if m.disconnectedSince.IsZero() {
			m.disconnectedSince = time.Now()
		}
		if err != nil {
			m.lastError = fmt.Sprintf("reconnecting to WhatsApp (%v)", err)
		}
		m.updatedAt = time.Now().Unix()
		return true
	}
}

func (m *Manager) evaluateReconnectTick(
	ctx context.Context,
	cli reconnectClient,
	paired bool,
	state string,
	failReason events.ConnectFailureReason,
	disconnectedSince time.Time,
	now time.Time,
	wallJump bool,
) reconnectAction {
	if !paired || cli == nil || isTerminalWAState(state, failReason) {
		return reconnectActionNone
	}
	if cli.IsConnected() {
		if !wallJump {
			return reconnectActionNone
		}
		pCtx, cancel := context.WithTimeout(ctx, sleepProbeTimeout)
		err := cli.SendPresence(pCtx, types.PresenceUnavailable)
		cancel()
		if err == nil {
			return reconnectActionProbeOK
		}
		if m.logger != nil {
			m.logger.Printf("WhatsApp socket stale after system wake (%v); resetting connection", err)
		}
		cli.ResetConnection()
		return reconnectActionReset
	}
	if disconnectedSince.IsZero() || now.Sub(disconnectedSince) < reconnectGracePeriod {
		return reconnectActionNone
	}
	if !m.reconnectRunning.CompareAndSwap(false, true) {
		return reconnectActionNone
	}
	defer m.reconnectRunning.Store(false)
	if cli.IsConnected() {
		return reconnectActionNone
	}
	if err := cli.Connect(); err != nil && !errors.Is(err, whatsmeow.ErrAlreadyConnected) {
		m.mu.Lock()
		if !m.closed && !isTerminalWAState(m.state, m.connectFailReason) {
			m.lastError = fmt.Sprintf("reconnecting to WhatsApp (%v)", err)
			m.updatedAt = time.Now().Unix()
		}
		m.mu.Unlock()
	}
	return reconnectActionConnect
}

// startReconnectWatchdog recovers paired sessions stuck disconnected after boot-while-offline
// or laptop sleep/wake half-open TCP sockets, without fighting terminal server states.
func (m *Manager) startReconnectWatchdog() {
	m.reconnectLoopOnce.Do(func() {
		base := m.lifecycleCtx()
		go func() {
			ticker := time.NewTicker(reconnectWatchdogInterval)
			defer ticker.Stop()
			lastWallUnix := time.Now().Unix()
			for {
				select {
				case <-base.Done():
					return
				case <-ticker.C:
					now := time.Now()
					nowUnix := now.Unix()
					wallJump := nowUnix-lastWallUnix > int64(sleepWakeJumpThreshold.Seconds())
					lastWallUnix = nowUnix

					m.mu.RLock()
					closed := m.closed
					cli := m.client
					state := m.state
					reason := m.connectFailReason
					discSince := m.disconnectedSince
					m.mu.RUnlock()
					if closed {
						return
					}
					if cli == nil || cli.Store == nil || cli.Store.ID == nil {
						continue
					}
					m.evaluateReconnectTick(base, cli, true, state, reason, discSince, now, wallJump)
				}
			}
		}()
	})
}

// appStateRunner abstracts whatsmeow's app-state send/fetch methods for unit tests.
type appStateRunner interface {
	SendAppState(ctx context.Context, patch appstate.PatchInfo) error
	FetchAppState(ctx context.Context, name appstate.WAPatchName, fullSync, onlyIfNotSynced bool) error
}

// isAppStateDiverged reports whether SendAppState failed because the local app-state
// collection diverged from WhatsApp's server state (LTHash / MAC mismatch on 409 conflict).
func isAppStateDiverged(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, appstate.ErrMismatchingLTHash) {
		return true
	}
	if !errors.Is(err, whatsmeow.ErrAppStateUpdate) {
		return false
	}
	return errors.Is(err, appstate.ErrMismatchingPatchMAC) ||
		errors.Is(err, appstate.ErrMismatchingContentMAC) ||
		errors.Is(err, appstate.ErrMissingPreviousSetValueOperation)
}

func (m *Manager) sendAppState(ctx context.Context, cli *whatsmeow.Client, patch appstate.PatchInfo) error {
	return m.sendAppStateWithRecovery(ctx, cli, patch)
}

// sendAppStateWithRecovery sends an app-state patch and, if the collection has diverged
// from the server (LTHash/MAC mismatch), performs a serialized full resync of that
// single collection and retries the send once.
func (m *Manager) sendAppStateWithRecovery(ctx context.Context, cli appStateRunner, patch appstate.PatchInfo) error {
	err := cli.SendAppState(ctx, patch)
	if err == nil || !isAppStateDiverged(err) {
		return err
	}

	m.appStateMu.Lock()
	defer m.appStateMu.Unlock()

	// Another concurrent call may already have repaired this collection.
	if retryErr := cli.SendAppState(ctx, patch); retryErr == nil || !isAppStateDiverged(retryErr) {
		return retryErr
	}

	if m.logger != nil {
		m.logger.Printf("app-state collection %s diverged (%v); running full resync", patch.Type, err)
	}
	repairCtx, cancel := context.WithTimeout(ctx, appStateRepairTimeout)
	defer cancel()
	if syncErr := cli.FetchAppState(repairCtx, patch.Type, true, false); syncErr != nil {
		return fmt.Errorf("%w (full resync of %s failed: %w)", err, patch.Type, syncErr)
	}
	return cli.SendAppState(ctx, patch)
}

// pulsePresence sends a brief PresenceAvailable -> PresenceUnavailable pulse so WhatsApp
// counts this Linked Device as active (preventing the 14-day auto-logout warning) without
// leaving the user permanently shown as Online or suppressing mobile push notifications.
func (m *Manager) pulsePresence(cli *whatsmeow.Client) {
	if cli == nil || !cli.IsConnected() {
		return
	}
	base := m.lifecycleCtx()
	pCtx, cancel := context.WithTimeout(base, 10*time.Second)
	defer cancel()
	if err := cli.SendPresence(pCtx, types.PresenceAvailable); err != nil {
		return
	}
	t := time.NewTimer(presencePulseHold)
	select {
	case <-base.Done():
		t.Stop()
		return
	case <-t.C:
	}
	if !cli.IsConnected() {
		return
	}
	uCtx, uCancel := context.WithTimeout(base, 10*time.Second)
	defer uCancel()
	_ = cli.SendPresence(uCtx, types.PresenceUnavailable)
}

func (m *Manager) startPresenceKeepalive() {
	m.presenceLoopOnce.Do(func() {
		base := m.lifecycleCtx()
		go func() {
			ticker := time.NewTicker(presenceKeepaliveInterval)
			defer ticker.Stop()
			for {
				select {
				case <-base.Done():
					return
				case <-ticker.C:
					m.mu.RLock()
					cli := m.client
					closed := m.closed
					m.mu.RUnlock()
					if closed {
						return
					}
					if cli != nil && cli.IsConnected() {
						m.pulsePresence(cli)
					}
				}
			}
		}()
	})
}

func (m *Manager) setGroupAddressingMode(chatJID string, mode types.AddressingMode) {
	if chatJID == "" || mode == "" {
		return
	}
	m.mu.Lock()
	if m.groupAddrModes == nil {
		m.groupAddrModes = make(map[string]types.AddressingMode)
	}
	m.groupAddrModes[chatJID] = mode
	m.mu.Unlock()
}

func (m *Manager) getGroupAddressingMode(ctx context.Context, cli *whatsmeow.Client, target types.JID) types.AddressingMode {
	if target.Server != types.GroupServer {
		return ""
	}
	key := target.ToNonAD().String()
	m.mu.RLock()
	mode := m.groupAddrModes[key]
	m.mu.RUnlock()
	if mode != "" || cli == nil {
		return mode
	}
	gCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if info, err := cli.GetGroupInfo(gCtx, target); err == nil && info != nil && info.AddressingMode != "" {
		m.setGroupAddressingMode(key, info.AddressingMode)
		return info.AddressingMode
	}
	return ""
}

// resolveMentionJIDs resolves user-supplied mention targets while enforcing the privacy
// firewall and matching the destination group's addressing mode. In LID-addressed groups,
// WhatsApp requires @lid JIDs in ContextInfo.MentionedJID to actually tag/notify members.
func (m *Manager) resolveMentionJIDs(ctx context.Context, cli *whatsmeow.Client, target types.JID, mentions []string) ([]string, error) {
	if len(mentions) == 0 {
		return nil, nil
	}
	lidGroup := m.getGroupAddressingMode(ctx, cli, target) == types.AddressingModeLID
	out := make([]string, 0, len(mentions))
	seen := make(map[string]bool, len(mentions))

	for _, raw := range mentions {
		rawTrim := strings.TrimSpace(raw)
		if rawTrim == "" {
			continue
		}
		rawJID, rawErr := parseTargetJID(rawTrim)
		resolvedStr := m.resolveLID(rawTrim)
		if rawErr == nil && rawJID.Server == types.HiddenUserServer && resolvedStr == rawJID.String() && cli != nil && cli.Store != nil && cli.Store.LIDs != nil {
			if pn, err := cli.Store.LIDs.GetPNForLID(ctx, rawJID); err == nil && !pn.IsEmpty() {
				resolvedStr = pn.ToNonAD().String()
			}
		}
		canonJID, canonErr := parseTargetJID(resolvedStr)
		if canonErr != nil && rawErr != nil {
			continue
		}

		canonStr := ""
		if canonErr == nil && !canonJID.IsEmpty() {
			canonStr = canonJID.ToNonAD().String()
		}
		rawStr := ""
		if rawErr == nil && !rawJID.IsEmpty() {
			rawStr = rawJID.ToNonAD().String()
		}
		if err := m.checkNotBlocked(rawTrim, rawStr, canonStr); err != nil {
			return nil, err
		}

		chosen := canonStr
		if chosen == "" {
			chosen = rawStr
		}
		if lidGroup {
			switch {
			case rawErr == nil && rawJID.Server == types.HiddenUserServer:
				chosen = rawJID.ToNonAD().String()
			case canonErr == nil && canonJID.Server == types.DefaultUserServer:
				if lid := m.resolvePNToLID(ctx, cli, canonJID); lid != "" {
					chosen = lid
				}
			}
		}
		if chosen != "" && !seen[chosen] {
			seen[chosen] = true
			out = append(out, chosen)
		}
	}
	return out, nil
}

func (m *Manager) resolvePNToLID(ctx context.Context, cli *whatsmeow.Client, pn types.JID) string {
	clean := pn.ToNonAD()
	if clean.IsEmpty() || clean.Server != types.DefaultUserServer {
		return ""
	}
	if cli != nil && cli.Store != nil && cli.Store.LIDs != nil {
		if lid, err := cli.Store.LIDs.GetLIDForPN(ctx, clean); err == nil && !lid.IsEmpty() {
			return lid.ToNonAD().String()
		}
	}
	if m.db != nil {
		if lid := m.db.ResolvePNToLID(clean.String()); lid != "" {
			return lid
		}
	}
	return ""
}

// resolveGroupParticipantForTarget converts a participant JID (or our own JID) to @lid
// when targeting a LID-addressed group so quote-replies, reactions, and group-admin revokes
// match WhatsApp's expected participant identifier.
func (m *Manager) resolveGroupParticipantForTarget(ctx context.Context, cli *whatsmeow.Client, target, participant types.JID) types.JID {
	clean := participant.ToNonAD()
	if target.Server != types.GroupServer || clean.IsEmpty() {
		return clean
	}
	if m.getGroupAddressingMode(ctx, cli, target) != types.AddressingModeLID {
		return clean
	}
	if clean.Server == types.HiddenUserServer {
		return clean
	}
	if cli != nil && cli.Store != nil && cli.Store.ID != nil && clean.User == cli.Store.ID.User && !cli.Store.LID.IsEmpty() {
		return cli.Store.LID.ToNonAD()
	}
	if lidStr := m.resolvePNToLID(ctx, cli, clean); lidStr != "" {
		if parsed, err := types.ParseJID(lidStr); err == nil && !parsed.IsEmpty() {
			return parsed.ToNonAD()
		}
	}
	return clean
}

var inlineMentionRe = regexp.MustCompile(`(?:^|[\s(\[.,;:!?])@(\d{8,20})\b`)

// extractInlineMentions scans message text for @<digits> mentions (8-14 digits -> phone JID,
// 15+ digits -> @lid) while ignoring email-like patterns (e.g. user@12345678.com).
func extractInlineMentions(text string) []string {
	if !strings.ContainsRune(text, '@') {
		return nil
	}
	matches := inlineMentionRe.FindAllStringSubmatchIndex(text, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]bool, len(matches))
	for _, loc := range matches {
		digits := text[loc[2]:loc[3]]
		// Ignore domain-like patterns such as @12345678.com
		if loc[3] < len(text) && text[loc[3]] == '.' {
			continue
		}
		var jid string
		if len(digits) >= 15 {
			jid = digits + "@lid"
		} else {
			jid = digits + "@s.whatsapp.net"
		}
		if !seen[jid] {
			seen[jid] = true
			out = append(out, jid)
		}
	}
	return out
}

func mergeMentions(explicit []string, text string) []string {
	inline := extractInlineMentions(text)
	if len(inline) == 0 {
		return explicit
	}
	if len(explicit) == 0 {
		return inline
	}
	out := make([]string, 0, len(explicit)+len(inline))
	out = append(out, explicit...)
	out = append(out, inline...)
	return out
}

func outgoingReplyMeta(orig *db.Message) (sender, preview string) {
	if orig == nil {
		return "", ""
	}
	if orig.FromMe {
		sender = "Me"
	} else {
		sender = firstNonEmpty(orig.SenderName, orig.SenderJID)
	}
	preview = firstNonEmpty(orig.Body, orig.MediaCaption, orig.MediaFilename)
	if preview == "" && orig.MsgType != "" {
		preview = "[" + orig.MsgType + "]"
	}
	preview = strings.ReplaceAll(strings.TrimSpace(preview), "\n", " ")
	runes := []rune(preview)
	if len(runes) > 120 {
		preview = string(runes[:120]) + "..."
	}
	return sender, preview
}

// extractHistoryEmbeddedReactions converts reactions embedded directly on a
// HistorySync WebMessageInfo (webMsg.GetReactions()) into db.Reaction rows.
func (m *Manager) extractHistoryEmbeddedReactions(ctx context.Context, chatJID, targetMsgID string, msgTS int64, raw []*waWeb.Reaction, localLIDs map[string]string) []db.Reaction {
	if chatJID == "" || targetMsgID == "" || len(raw) == 0 {
		return nil
	}
	var ownJID string
	m.mu.RLock()
	if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
		ownJID = m.client.Store.ID.ToNonAD().String()
	}
	m.mu.RUnlock()

	out := make([]db.Reaction, 0, len(raw))
	for _, r := range raw {
		if r == nil {
			continue
		}
		key := r.GetKey()
		fromMe := key.GetFromMe()
		var senderRaw string
		var senderName string
		switch {
		case fromMe:
			senderRaw = ownJID
			senderName = "Me"
		case strings.TrimSpace(key.GetParticipant()) != "":
			senderRaw = strings.TrimSpace(key.GetParticipant())
		case strings.TrimSpace(key.GetRemoteJID()) != "" && !strings.HasSuffix(strings.TrimSpace(key.GetRemoteJID()), "@g.us"):
			senderRaw = strings.TrimSpace(key.GetRemoteJID())
		default:
			if !strings.HasSuffix(chatJID, "@g.us") {
				senderRaw = chatJID
			}
		}
		if senderRaw == "" {
			continue
		}
		senderJID := senderRaw
		if parsed, err := types.ParseJID(senderRaw); err == nil && !parsed.IsEmpty() {
			if norm := m.normalizeJID(ctx, parsed, localLIDs); norm != "" {
				senderJID = norm
			}
		} else {
			senderJID = resolveWithLocal(m.db, localLIDs, senderRaw)
		}
		if senderJID == "" {
			continue
		}
		ts := r.GetSenderTimestampMS() / 1000
		if ts <= 0 {
			ts = msgTS
		}
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		out = append(out, db.Reaction{
			ChatJID:     chatJID,
			TargetMsgID: targetMsgID,
			SenderJID:   senderJID,
			SenderName:  senderName,
			Emoji:       strings.TrimSpace(r.GetText()),
			Timestamp:   ts,
		})
	}
	return out
}
