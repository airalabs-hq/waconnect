package wa

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/airalabs-hq/waconnect/internal/db"
	"google.golang.org/protobuf/proto"
)

const (
	presenceKeepaliveInterval = 12 * time.Hour
	presencePulseHold         = 2 * time.Second
	appStateRepairTimeout     = 30 * time.Second
	appStateResyncCooldown    = 5 * time.Minute
	appStateCatchUpTimeout    = 60 * time.Second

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

// isAppStateDiverged reports whether an app-state send or fetch failed because the local
// collection diverged from WhatsApp's server state (LTHash / MAC mismatch or 409 conflict).
func isAppStateDiverged(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, appstate.ErrMismatchingLTHash) ||
		errors.Is(err, appstate.ErrMismatchingPatchMAC) ||
		errors.Is(err, appstate.ErrMismatchingContentMAC) ||
		errors.Is(err, appstate.ErrMismatchingIndexMAC) ||
		errors.Is(err, appstate.ErrMissingPreviousSetValueOperation) ||
		errors.Is(err, whatsmeow.ErrAppStateUpdate)
}

// resyncAppStateCollection runs a serialized, per-collection 5-minute cooldown-guarded
// full FetchAppState to self-heal diverged app-state collections without resync storms.
func (m *Manager) resyncAppStateCollection(ctx context.Context, cli appStateRunner, name appstate.WAPatchName, reason string) error {
	if cli == nil || name == "" {
		return nil
	}
	m.appStateMu.Lock()
	defer m.appStateMu.Unlock()

	now := time.Now()
	m.mu.Lock()
	if m.appStateResyncAt == nil {
		m.appStateResyncAt = make(map[appstate.WAPatchName]time.Time)
	}
	if last, ok := m.appStateResyncAt[name]; ok && now.Sub(last) < appStateResyncCooldown {
		m.mu.Unlock()
		return nil
	}
	m.appStateResyncAt[name] = now
	m.mu.Unlock()

	if m.logger != nil {
		m.logger.Printf("app-state collection %s diverged (%s); running full resync", name, reason)
	}
	repairCtx, cancel := context.WithTimeout(ctx, appStateRepairTimeout)
	defer cancel()
	return cli.FetchAppState(repairCtx, name, true, false)
}

// catchUpAppState incrementally refreshes all WhatsApp app-state collections after
// OfflineSyncCompleted, falling back to a cooldown-guarded full resync on divergence.
func (m *Manager) catchUpAppState(cli *whatsmeow.Client) {
	if cli == nil || !cli.IsConnected() {
		return
	}
	if !m.appStateCatchUpRunning.CompareAndSwap(false, true) {
		return
	}
	defer m.appStateCatchUpRunning.Store(false)

	ctx, cancel := context.WithTimeout(m.lifecycleCtx(), appStateCatchUpTimeout)
	defer cancel()
	for _, name := range appstate.AllPatchNames {
		if ctx.Err() != nil || !cli.IsConnected() {
			return
		}
		stepCtx, stepCancel := context.WithTimeout(ctx, 15*time.Second)
		err := cli.FetchAppState(stepCtx, name, false, false)
		stepCancel()
		if err != nil && isAppStateDiverged(err) {
			if syncErr := m.resyncAppStateCollection(ctx, cli, name, err.Error()); syncErr != nil && m.logger != nil {
				m.logger.Printf("app-state catch-up resync for %s failed: %v", name, syncErr)
			}
		}
	}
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

// ensureRecipientLID pre-warms whatsmeow's LID cache via IsOnWhatsApp when sending to a
// brand-new phone number with no local LID mapping yet, avoiding "no LID found" send failures.
func (m *Manager) ensureRecipientLID(ctx context.Context, cli *whatsmeow.Client, target types.JID) {
	if cli == nil || target.Server != types.DefaultUserServer || target.User == "" {
		return
	}
	if m.resolvePNToLID(ctx, cli, target) != "" {
		return
	}
	key := target.ToNonAD().String()
	now := time.Now()
	m.mu.Lock()
	if m.checkedPhones == nil {
		m.checkedPhones = make(map[string]time.Time)
	}
	if last, ok := m.checkedPhones[key]; ok && now.Sub(last) < 10*time.Minute {
		m.mu.Unlock()
		return
	}
	if len(m.checkedPhones) > 512 {
		for k, ts := range m.checkedPhones {
			if now.Sub(ts) >= 10*time.Minute {
				delete(m.checkedPhones, k)
			}
		}
		if len(m.checkedPhones) > 512 {
			m.checkedPhones = make(map[string]time.Time)
		}
	}
	m.checkedPhones[key] = now
	m.mu.Unlock()

	qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	res, err := cli.IsOnWhatsApp(qCtx, []string{"+" + target.User})
	if err == nil && m.db != nil {
		if cli.Store != nil && cli.Store.LIDs != nil {
			if lid, lErr := cli.Store.LIDs.GetLIDForPN(qCtx, target.ToNonAD()); lErr == nil && !lid.IsEmpty() {
				_ = m.db.UpsertLID(ctx, lid.ToNonAD().String(), key)
			}
		}
		for _, r := range res {
			if r.IsIn && r.JID.Server == types.HiddenUserServer {
				_ = m.db.UpsertLID(ctx, r.JID.ToNonAD().String(), key)
			}
		}
	}
}

// attachChatEphemeral injects ContextInfo.Expiration when the target chat has an active
// disappearing-messages timer so outbound messages honor WhatsApp's per-chat ephemeral policy.
func (m *Manager) attachChatEphemeral(canonical string, ci *waE2E.ContextInfo) *waE2E.ContextInfo {
	if m.db == nil || canonical == "" {
		return ci
	}
	exp := m.db.ChatEphemeralExpiration(canonical)
	if exp == 0 {
		return ci
	}
	if ci == nil {
		ci = &waE2E.ContextInfo{}
	}
	ci.Expiration = proto.Uint32(exp)
	return ci
}

// extractHistoryCallLogs converts phone call logs delivered inside HistorySync payloads
// (calls placed/answered/missed on the primary phone while offline) into local call messages.
func (m *Manager) extractHistoryCallLogs(ctx context.Context, recs []*waSyncAction.CallLogRecord, localLIDs map[string]string) []db.Message {
	if len(recs) == 0 {
		return nil
	}
	var ownJID, ownLID string
	m.mu.RLock()
	if m.client != nil && m.client.Store != nil {
		if m.client.Store.ID != nil {
			ownJID = m.client.Store.ID.ToNonAD().String()
		}
		if !m.client.Store.LID.IsEmpty() {
			ownLID = m.client.Store.LID.ToNonAD().String()
		}
	}
	m.mu.RUnlock()

	out := make([]db.Message, 0, len(recs))
	for _, r := range recs {
		if r == nil {
			continue
		}
		startTS := r.GetStartTime()
		if startTS > 1_000_000_000_000 {
			startTS = startTS / 1000
		}
		if startTS <= 0 {
			continue
		}
		callID := strings.TrimSpace(r.GetCallID())
		if callID == "" {
			callID = fmt.Sprintf("hist_%d", startTS)
		}
		groupRaw := strings.TrimSpace(r.GetGroupJID())
		isGroup := groupRaw != ""
		var rawPeer string
		if isGroup {
			rawPeer = groupRaw
		} else {
			for _, p := range r.GetParticipants() {
				pj := strings.TrimSpace(p.GetUserJID())
				if pj == "" {
					continue
				}
				norm := m.normalizeRawJID(ctx, pj, localLIDs)
				if norm != "" && norm != ownJID && norm != ownLID {
					rawPeer = norm
					break
				}
			}
			if rawPeer == "" {
				rawPeer = strings.TrimSpace(r.GetCallCreatorJID())
			}
		}
		chatJID := m.normalizeRawJID(ctx, rawPeer, localLIDs)
		if chatJID == "" {
			continue
		}
		if !isGroup && ((ownJID != "" && chatJID == ownJID) || (ownLID != "" && chatJID == ownLID)) {
			continue
		}

		mediaLabel := "voice call"
		if r.GetIsVideo() {
			mediaLabel = "video call"
		}
		incoming := r.GetIsIncoming()
		dir := "Outgoing"
		if incoming {
			dir = "Incoming"
		}
		dur := r.GetDuration()
		resName := strings.ToLower(strings.TrimSpace(r.GetCallResult().String()))
		var body string
		switch {
		case resName == "missed" || resName == "missed_group":
			body = fmt.Sprintf("[Missed %s (call_id:%s)]", mediaLabel, callID)
		case resName == "rejected":
			body = fmt.Sprintf("[Rejected %s (call_id:%s)]", mediaLabel, callID)
		case resName == "canceled" || resName == "cancelled":
			body = fmt.Sprintf("[Cancelled %s (call_id:%s)]", mediaLabel, callID)
		case dur > 0:
			body = fmt.Sprintf("[%s %s, %s (call_id:%s)]", dir, mediaLabel, formatCallDuration(dur), callID)
		default:
			body = fmt.Sprintf("[%s %s (call_id:%s)]", dir, mediaLabel, callID)
		}
		senderJID := chatJID
		senderName := ""
		if !incoming {
			senderJID = ownJID
			senderName = "Me"
		} else if isGroup {
			senderJID = m.normalizeRawJID(ctx, r.GetCallCreatorJID(), localLIDs)
			if senderJID == "" || senderJID == chatJID {
				senderJID = ""
				for _, p := range r.GetParticipants() {
					norm := m.normalizeRawJID(ctx, p.GetUserJID(), localLIDs)
					if norm != "" && norm != ownJID && norm != ownLID && norm != chatJID {
						senderJID = norm
						break
					}
				}
			}
		}
		out = append(out, db.Message{
			ChatJID:    chatJID,
			ID:         "call_" + callID,
			SenderJID:  senderJID,
			SenderName: senderName,
			FromMe:     !incoming,
			Timestamp:  startTS,
			MsgType:    "call",
			Body:       body,
		})
	}
	return out
}

func (m *Manager) normalizeRawJID(ctx context.Context, raw string, localLIDs map[string]string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if parsed, err := types.ParseJID(raw); err == nil && !parsed.IsEmpty() {
		return m.normalizeJID(ctx, parsed, localLIDs)
	}
	return resolveWithLocal(m.db, localLIDs, raw)
}

func formatCallDuration(sec int64) string {
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	mins := sec / 60
	rem := sec % 60
	if mins < 60 {
		if rem == 0 {
			return fmt.Sprintf("%dm", mins)
		}
		return fmt.Sprintf("%dm%ds", mins, rem)
	}
	hrs := mins / 60
	mins = mins % 60
	return fmt.Sprintf("%dh%dm", hrs, mins)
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

// extractHistoryEmbeddedPollVotes converts decrypted poll votes embedded on a HistorySync
// WebMessageInfo (webMsg.GetPollUpdates()) into db.PollVote rows.
func (m *Manager) extractHistoryEmbeddedPollVotes(ctx context.Context, chatJID, pollMsgID string, msgTS int64, poll *db.Poll, raw []*waWeb.PollUpdate, localLIDs map[string]string) []db.PollVote {
	if chatJID == "" || pollMsgID == "" || len(raw) == 0 {
		return nil
	}
	var ownJID string
	m.mu.RLock()
	if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
		ownJID = m.client.Store.ID.ToNonAD().String()
	}
	m.mu.RUnlock()

	if poll == nil && m.db != nil {
		poll, _ = m.db.GetPoll(ctx, chatJID, pollMsgID)
	}
	out := make([]db.PollVote, 0, len(raw))
	for _, pu := range raw {
		if pu == nil || pu.GetVote() == nil {
			continue
		}
		key := pu.GetPollUpdateMessageKey()
		fromMe := key.GetFromMe()
		var voterRaw, voterName string
		switch {
		case fromMe:
			voterRaw = ownJID
			voterName = "Me"
		case strings.TrimSpace(key.GetParticipant()) != "":
			voterRaw = strings.TrimSpace(key.GetParticipant())
		case strings.TrimSpace(key.GetRemoteJID()) != "" && !strings.HasSuffix(strings.TrimSpace(key.GetRemoteJID()), "@g.us"):
			voterRaw = strings.TrimSpace(key.GetRemoteJID())
		default:
			if !strings.HasSuffix(chatJID, "@g.us") {
				voterRaw = chatJID
			}
		}
		voterJID := m.normalizeRawJID(ctx, voterRaw, localLIDs)
		if voterJID == "" {
			continue
		}
		ts := pu.GetSenderTimestampMS() / 1000
		if ts <= 0 {
			ts = pu.GetServerTimestampMS() / 1000
		}
		if ts <= 0 {
			ts = msgTS
		}
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		out = append(out, db.PollVote{
			ChatJID:   chatJID,
			PollMsgID: pollMsgID,
			VoterJID:  voterJID,
			VoterName: voterName,
			Selected:  resolvePollVoteHashes(poll, pu.GetVote().GetSelectedOptions()),
			UpdatedAt: ts,
		})
	}
	return out
}

// extractHistoryEmbeddedEventResponses converts decrypted event RSVPs embedded on a
// HistorySync WebMessageInfo (webMsg.GetEventResponses()) into db.EventResponse rows.
func (m *Manager) extractHistoryEmbeddedEventResponses(ctx context.Context, chatJID, eventMsgID string, msgTS int64, raw []*waWeb.EventResponse, localLIDs map[string]string) []db.EventResponse {
	if chatJID == "" || eventMsgID == "" || len(raw) == 0 {
		return nil
	}
	var ownJID string
	m.mu.RLock()
	if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
		ownJID = m.client.Store.ID.ToNonAD().String()
	}
	m.mu.RUnlock()

	out := make([]db.EventResponse, 0, len(raw))
	for _, er := range raw {
		if er == nil || er.GetEventResponseMessage() == nil {
			continue
		}
		respStr := formatEventResponseType(er.GetEventResponseMessage().GetResponse())
		if respStr == "" {
			continue
		}
		key := er.GetEventResponseMessageKey()
		fromMe := key.GetFromMe()
		var senderRaw, senderName string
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
		senderJID := m.normalizeRawJID(ctx, senderRaw, localLIDs)
		if senderJID == "" {
			continue
		}
		ts := er.GetEventResponseMessage().GetTimestampMS() / 1000
		if ts <= 0 {
			ts = er.GetTimestampMS() / 1000
		}
		if ts <= 0 {
			ts = msgTS
		}
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		out = append(out, db.EventResponse{
			ChatJID:    chatJID,
			EventMsgID: eventMsgID,
			SenderJID:  senderJID,
			SenderName: senderName,
			Response:   respStr,
			Timestamp:  ts,
		})
	}
	return out
}

func validateProxyURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid proxy URL: %w", err)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("unsupported proxy URL scheme %q (expected http, https, socks5, or socks5h)", u.Scheme)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return nil, fmt.Errorf("proxy URL must include a host")
	}
	return u, nil
}

func maskProxyURL(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "<invalid-proxy-url>"
	}
	if u.User != nil {
		u.User = url.UserPassword(u.User.Username(), "***")
	}
	return u.String()
}

func applyProxyToClient(cli *whatsmeow.Client, rawURL string) error {
	if cli == nil {
		return nil
	}
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		cli.SetProxy(nil)
		return nil
	}
	u, err := validateProxyURL(trimmed)
	if err != nil {
		return err
	}
	// Go's golang.org/x/net/proxy SOCKS5 dialer passes hostnames directly to the proxy
	// (equivalent to socks5h), while whatsmeow's SetProxyAddress checks Scheme == "socks5".
	norm := *u
	norm.Scheme = strings.ToLower(norm.Scheme)
	if norm.Scheme == "socks5h" {
		norm.Scheme = "socks5"
	}
	return cli.SetProxyAddress(norm.String())
}

func normalizeWALogLevel(level string) string {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "ERROR", "WARN", "INFO", "DEBUG":
		return strings.ToUpper(strings.TrimSpace(level))
	default:
		return "OFF"
	}
}

type managerWALogger struct {
	module   string
	minLevel int
	logger   *log.Logger
}

func waLogLevelRank(level string) int {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "DEBUG":
		return 0
	case "INFO":
		return 1
	case "WARN":
		return 2
	case "ERROR":
		return 3
	default:
		return 99
	}
}

func newManagerWALogger(module, level string, logger *log.Logger) waLog.Logger {
	norm := normalizeWALogLevel(level)
	if norm == "OFF" {
		return waLog.Noop
	}
	if logger == nil {
		logger = log.New(os.Stderr, "", log.LstdFlags)
	}
	return &managerWALogger{
		module:   module,
		minLevel: waLogLevelRank(norm),
		logger:   logger,
	}
}

func (l *managerWALogger) output(level string, msg string, args ...any) {
	if waLogLevelRank(level) < l.minLevel || l.logger == nil {
		return
	}
	text := fmt.Sprintf(msg, args...)
	if len(text) > 512 {
		text = text[:512] + "...(truncated)"
	}
	l.logger.Printf("[%s %s] %s", l.module, level, text)
}

func (l *managerWALogger) Errorf(msg string, args ...any) { l.output("ERROR", msg, args...) }
func (l *managerWALogger) Warnf(msg string, args ...any)  { l.output("WARN", msg, args...) }
func (l *managerWALogger) Infof(msg string, args ...any)  { l.output("INFO", msg, args...) }
func (l *managerWALogger) Debugf(msg string, args ...any) { l.output("DEBUG", msg, args...) }
func (l *managerWALogger) Sub(mod string) waLog.Logger {
	return &managerWALogger{
		module:   l.module + "/" + mod,
		minLevel: l.minLevel,
		logger:   l.logger,
	}
}
