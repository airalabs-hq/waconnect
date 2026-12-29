package wa

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"

	"github.com/airalabs-hq/waconnect/internal/db"
)

const (
	presenceKeepaliveInterval = 12 * time.Hour
	presencePulseHold         = 2 * time.Second
	appStateRepairTimeout     = 30 * time.Second
)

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
