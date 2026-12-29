package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// FirewallModeBlocklist (default) allows all chats except those in blocked_chats.
	FirewallModeBlocklist = "blocklist"
	// FirewallModeAllowlist is fail-closed: only chats in allowed_chats (and not in blocked_chats)
	// can be read, searched, exported, messaged, managed, or called.
	FirewallModeAllowlist = "allowlist"
	// FirewallModeSendAllowlist lets AI read all unblocked chats, while restricting outbound
	// sends, calls, scheduled dispatches, and auto-replies to chats in allowed_chats.
	FirewallModeSendAllowlist = "send_allowlist"
)

// NormalizeFirewallMode validates and canonicalizes a firewall mode string.
func NormalizeFirewallMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "blocklist", "block", "default":
		return FirewallModeBlocklist, nil
	case "allowlist", "allow", "whitelist", "strict":
		return FirewallModeAllowlist, nil
	case "send_allowlist", "send-allowlist", "send_only", "send-only", "send_whitelist":
		return FirewallModeSendAllowlist, nil
	default:
		return "", fmt.Errorf("invalid firewall mode %q (expected blocklist, allowlist, or send_allowlist)", raw)
	}
}

// FirewallMode returns the active privacy firewall mode, syncing any external CLI changes.
func (d *DB) FirewallMode() string {
	d.maybeSyncFirewall()
	d.mu.RLock()
	mode := d.fwMode
	d.mu.RUnlock()
	if mode == "" {
		return FirewallModeBlocklist
	}
	return mode
}

func (d *DB) maybeSyncFirewall() {
	if d.fwStampPath == "" {
		return
	}
	now := time.Now().UnixNano()
	last := d.lastFWStatNano.Load()
	if now-last > int64(250*time.Millisecond) && d.lastFWStatNano.CompareAndSwap(last, now) {
		d.SyncExternalFirewall(context.Background())
	}
}

// IsExplicitlyBlocked returns true in O(1) if jid (or its resolved @lid, AD-stripped JID,
// or raw phone) is explicitly listed in blocked_chats, ignoring allowlist mode.
func (d *DB) IsExplicitlyBlocked(jid string) bool {
	d.maybeSyncFirewall()
	trimmed := strings.TrimSpace(jid)
	if trimmed == "" {
		return false
	}
	canon := canonicalJIDKey(trimmed)
	resolved := d.ResolveLID(canon)
	var phoneJID string
	if !strings.ContainsRune(canon, '@') {
		if digs := stripNonDigits(canon); len(digs) >= 7 {
			phoneJID = digs + "@s.whatsapp.net"
		}
	}
	d.mu.RLock()
	blk := d.blocked[resolved] || d.blocked[canon] || d.blocked[trimmed] || (phoneJID != "" && d.blocked[phoneJID])
	d.mu.RUnlock()
	return blk
}

// IsSendBlocked reports whether outbound sends/calls/auto-replies to chatJID are blocked
// by either the privacy blocklist, strict allowlist mode, or send_allowlist mode.
func (d *DB) IsSendBlocked(chatJID string) bool {
	if d.IsBlocked(chatJID) {
		return true
	}
	trimmed := strings.TrimSpace(chatJID)
	if trimmed == "" {
		return false
	}
	canon := canonicalJIDKey(trimmed)
	resolved := d.ResolveLID(canon)
	var phoneJID string
	if !strings.ContainsRune(canon, '@') {
		if digs := stripNonDigits(canon); len(digs) >= 7 {
			phoneJID = digs + "@s.whatsapp.net"
		}
	}
	d.mu.RLock()
	mode := d.fwMode
	allowed := d.allowed[resolved] || d.allowed[canon] || d.allowed[trimmed] || (phoneJID != "" && d.allowed[phoneJID])
	d.mu.RUnlock()
	if mode == FirewallModeSendAllowlist || mode == FirewallModeAllowlist {
		return !allowed
	}
	return false
}

// SetFirewallMode switches between blocklist (default), allowlist, and send_allowlist
// and notifies any running daemon immediately via the cross-process firewall stamp.
func (d *DB) SetFirewallMode(ctx context.Context, rawMode string) (string, error) {
	mode, err := NormalizeFirewallMode(rawMode)
	if err != nil {
		return "", err
	}
	if _, err := d.w.ExecContext(ctx, `
		INSERT INTO firewall_settings(key, value) VALUES('mode', ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, mode); err != nil {
		return "", err
	}
	d.mu.Lock()
	d.fwMode = mode
	d.rebuildDirIndexLocked()
	stampPath, stampVal := d.nextFWStampLocked()
	d.mu.Unlock()
	d.writeFWStampFile(stampPath, stampVal)
	return mode, nil
}

// SetChatAllowed adds or removes a chat from allowed_chats (used by allowlist & send_allowlist modes).
func (d *DB) SetChatAllowed(ctx context.Context, chatJID string, allowed bool) error {
	resolved := canonicalJIDKey(d.ResolveLID(strings.TrimSpace(chatJID)))
	if resolved == "" {
		return nil
	}
	if !strings.ContainsRune(resolved, '@') {
		if digs := stripNonDigits(resolved); len(digs) >= 7 {
			resolved = digs + "@s.whatsapp.net"
		}
	}
	now := time.Now().Unix()
	if allowed {
		if _, err := d.w.ExecContext(ctx, `
			INSERT INTO allowed_chats(jid, allowed_at) VALUES(?, ?)
			ON CONFLICT(jid) DO UPDATE SET allowed_at = excluded.allowed_at
		`, resolved, now); err != nil {
			return err
		}
	} else {
		if _, err := d.w.ExecContext(ctx, `
			DELETE FROM allowed_chats
			WHERE jid = ? OR jid IN (SELECT lid FROM lid_map WHERE phone_jid = ?)
		`, resolved, resolved); err != nil {
			return err
		}
	}
	d.mu.Lock()
	if allowed {
		d.allowed[resolved] = true
	} else {
		delete(d.allowed, resolved)
		for lid, pn := range d.lids {
			if pn == resolved {
				delete(d.allowed, lid)
				delete(d.allowed, canonicalJIDKey(lid))
			}
		}
	}
	d.rebuildDirIndexLocked()
	stampPath, stampVal := d.nextFWStampLocked()
	d.mu.Unlock()
	d.writeFWStampFile(stampPath, stampVal)
	return nil
}

// AllowedChats returns all chats explicitly listed in allowed_chats.
func (d *DB) AllowedChats(ctx context.Context) ([]Chat, error) {
	d.maybeSyncFirewall()
	rows, err := d.r.QueryContext(ctx, `
		SELECT a.jid, COALESCE(c.name, ''), COALESCE(c.phone, ''), COALESCE(c.lid, ''), COALESCE(c.is_group, 0), COALESCE(c.last_message_at, 0)
		FROM allowed_chats a
		LEFT JOIN chats c ON c.jid = a.jid
		ORDER BY a.allowed_at DESC, a.jid ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chat
	for rows.Next() {
		var ch Chat
		var isGroup int
		if err := rows.Scan(&ch.JID, &ch.Name, &ch.Phone, &ch.LID, &isGroup, &ch.LastMessageAt); err == nil {
			ch.IsGroup = isGroup != 0
			if ch.Name == "" {
				ch.Name = d.ChatName(ch.JID)
			}
			if ch.Phone == "" {
				ch.Phone = phoneFromJID(ch.JID)
			}
			out = append(out, ch)
		}
	}
	return out, rows.Err()
}

// ResolveChatAny resolves a chat or contact by JID, phone, or name even when allowlist/blocklist
// currently hides it from MCP tools (used by CLI `waconnect firewall allow/disallow/unblock`).
func (d *DB) ResolveChatAny(input string) (*Chat, []Chat) {
	q := strings.TrimSpace(input)
	if q == "" {
		return nil, nil
	}
	resolved := d.ResolveLID(q)
	qLower := foldAccents(q)
	qDigits := stripNonDigits(q)

	d.mu.RLock()
	defer d.mu.RUnlock()

	if ch, ok := d.chatsByJID[resolved]; ok {
		cp := ch
		return &cp, nil
	}
	if ct, ok := d.contactsByJID[resolved]; ok {
		return &Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID}, nil
	}

	var exact, fuzzy []Chat
	seen := make(map[string]bool)
	check := func(ch Chat, names ...string) {
		if seen[ch.JID] {
			return
		}
		isExact := strings.EqualFold(ch.JID, q) || (qDigits != "" && len(qDigits) >= 7 && ch.Phone == qDigits)
		isFuzzy := strings.Contains(strings.ToLower(ch.JID), qLower) || (qDigits != "" && len(qDigits) >= 4 && strings.Contains(ch.Phone, qDigits))
		for _, n := range names {
			if n == "" {
				continue
			}
			nf := foldAccents(n)
			if nf == qLower {
				isExact = true
			} else if strings.Contains(nf, qLower) {
				isFuzzy = true
			}
		}
		if isExact {
			seen[ch.JID] = true
			exact = append(exact, ch)
		} else if isFuzzy {
			seen[ch.JID] = true
			fuzzy = append(fuzzy, ch)
		}
	}
	for jid, ch := range d.chatsByJID {
		ct := d.contactsByJID[jid]
		check(ch, ch.Name, ct.FullName, ct.PushName, ct.BusinessName)
	}
	for jid, ct := range d.contactsByJID {
		if _, ok := d.chatsByJID[jid]; ok {
			continue
		}
		ch := Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID}
		check(ch, ch.Name, ct.FullName, ct.PushName, ct.BusinessName)
	}
	if len(exact) == 1 {
		return &exact[0], nil
	}
	if len(exact) > 1 {
		return nil, exact
	}
	if len(fuzzy) == 1 {
		return &fuzzy[0], nil
	}
	if len(fuzzy) > 1 {
		return nil, fuzzy
	}
	if strings.Contains(q, "@") {
		return &Chat{JID: canonicalJIDKey(q), Phone: phoneFromJID(q)}, nil
	}
	if len(qDigits) >= 7 {
		jid := qDigits + "@s.whatsapp.net"
		return &Chat{JID: jid, Phone: qDigits}, nil
	}
	return nil, nil
}

func (d *DB) nextFWStampLocked() (string, string) {
	if d.fwStampPath == "" {
		return "", ""
	}
	return d.fwStampPath, fmt.Sprintf("%d-%d-%d", os.Getpid(), time.Now().UnixNano(), fwStampSeq.Add(1))
}

func (d *DB) writeFWStampFile(stampPath, stampVal string) {
	if stampPath == "" {
		return
	}
	d.fwStampMu.Lock()
	defer d.fwStampMu.Unlock()
	f, err := os.CreateTemp(filepath.Dir(stampPath), ".fw-*.tmp")
	if err != nil {
		return
	}
	tmpName := f.Name()
	_, wErr := f.WriteString(stampVal)
	cErr := f.Close()
	if wErr == nil && cErr == nil {
		_ = os.Chmod(tmpName, 0o600)
		var renErr error
		for attempt := 0; attempt < 5; attempt++ {
			if renErr = os.Rename(tmpName, stampPath); renErr == nil {
				break
			}
			if attempt < 4 {
				time.Sleep(time.Duration(15*(attempt+1)) * time.Millisecond)
			}
		}
		if renErr == nil {
			if fi, sErr := os.Stat(stampPath); sErr == nil {
				d.mu.Lock()
				d.lastFWStamp = stampVal
				d.lastFWModNano = fi.ModTime().UnixNano()
				d.lastFWSize = fi.Size()
				d.lastFWInfo = fi
				d.mu.Unlock()
			}
			return
		}
	}
	_ = os.Remove(tmpName)
}

// ApplyEnvFirewallOverrides optionally applies WACONNECT_FIREWALL_MODE and
// WACONNECT_ALLOWED_CHATS (comma-separated JIDs/phones) on startup for headless/Docker setups.
func (d *DB) ApplyEnvFirewallOverrides(ctx context.Context) error {
	if raw := strings.TrimSpace(os.Getenv("WACONNECT_ALLOWED_CHATS")); raw != "" {
		for _, tok := range strings.Split(raw, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				if err := d.SetChatAllowed(ctx, t, true); err != nil {
					return err
				}
			}
		}
	}
	if rawMode := strings.TrimSpace(os.Getenv("WACONNECT_FIREWALL_MODE")); rawMode != "" {
		if _, err := d.SetFirewallMode(ctx, rawMode); err != nil {
			return err
		}
	}
	return nil
}
