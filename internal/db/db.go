package db

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// DB wraps a WAL SQLite database with split write/read pools, FTS5 triggers,
// and in-memory O(1)/<50us caches for blocked chats, @lid mappings, and chat/contact resolution.
type DB struct {
	w *sql.DB // single-writer pool (MaxOpenConns=1)
	r *sql.DB // concurrent read pool (query_only=1 on file DBs)

	mu            sync.RWMutex
	blocked       map[string]bool
	lids          map[string]string
	chatsByJID    map[string]Chat
	contactsByJID map[string]Contact
}

type Chat struct {
	JID               string `json:"jid"`
	Name              string `json:"name"`
	Phone             string `json:"phone,omitempty"`
	LID               string `json:"lid,omitempty"`
	IsGroup           bool   `json:"is_group"`
	UnreadCount       int    `json:"unread_count"`
	Archived          bool   `json:"archived"`
	Blocked           bool   `json:"blocked"`
	LastMessageAt     int64  `json:"last_message_at"`
	LastMessageText   string `json:"last_message_preview"`
	LastMessageFromMe bool   `json:"last_message_from_me"`
}

type Message struct {
	ChatJID       string `json:"chat_jid"`
	ChatName      string `json:"chat_name,omitempty"`
	ID            string `json:"id"`
	SenderJID     string `json:"sender_jid"`
	SenderName    string `json:"sender_name"`
	FromMe        bool   `json:"from_me"`
	Timestamp     int64  `json:"timestamp"`
	MsgType       string `json:"msg_type"`
	Body          string `json:"body"`
	MediaCaption  string `json:"media_caption,omitempty"`
	MediaMime     string `json:"media_mime,omitempty"`
	MediaFilename string `json:"media_filename,omitempty"`
	MediaMeta     string `json:"-"`
	Transcript    string `json:"transcript,omitempty"`
	ReplyToID     string `json:"reply_to_id,omitempty"`
}

type Contact struct {
	JID          string `json:"jid"`
	Phone        string `json:"phone,omitempty"`
	LID          string `json:"lid,omitempty"`
	FullName     string `json:"full_name,omitempty"`
	PushName     string `json:"push_name,omitempty"`
	BusinessName string `json:"business_name,omitempty"`
}

type Stats struct {
	Chats        int `json:"chats"`
	Messages     int `json:"messages"`
	Contacts     int `json:"contacts"`
	BlockedChats int `json:"blocked_chats"`
}

type Batch struct {
	LIDs     [][2]string
	Contacts []Contact
	Chats    []Chat
	Messages []Message
}

type ListFilter struct {
	Query          string
	OnlyGroups     bool
	OnlyDirect     bool
	OnlyUnreplied  bool
	IncludeBlocked bool
	Limit          int
}

type SearchOptions struct {
	Query           string
	ChatJID         string
	Sender          string
	MsgType         string
	AfterTS         int64
	BeforeTS        int64
	ContextMessages int
	Limit           int
}

type SearchHit struct {
	Message       Message   `json:"message"`
	ContextBefore []Message `json:"context_before,omitempty"`
	ContextAfter  []Message `json:"context_after,omitempty"`
}

type BriefChatItem struct {
	Chat           Chat      `json:"chat"`
	WaitingMinutes int64     `json:"waiting_minutes,omitempty"`
	MessageCount   int       `json:"message_count,omitempty"`
	Participants   []string  `json:"participants,omitempty"`
	RecentMessages []Message `json:"recent_messages,omitempty"`
}

type BriefData struct {
	Stats           Stats           `json:"stats"`
	UnrepliedDirect []BriefChatItem `json:"unreplied_direct"`
	ActiveGroups    []BriefChatItem `json:"active_groups,omitempty"`
	RecentMedia     []Message       `json:"recent_media,omitempty"`
}

type ChatSummary struct {
	MessageCount int      `json:"message_count"`
	FirstTS      int64    `json:"first_message_at,omitempty"`
	LastTS       int64    `json:"last_message_at,omitempty"`
	Contact      *Contact `json:"contact,omitempty"`
}

// DSN constructs a modernc.org/sqlite DSN tuned for WAL speed and safe concurrency.
func DSN(dbPath string, readOnly bool) string {
	if dbPath == ":memory:" {
		return "file::memory:?cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	}
	abs, err := filepath.Abs(dbPath)
	if err != nil {
		abs = dbPath
	}
	u := url.URL{Scheme: "file", Path: abs}
	q := "_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=cache_size(-16000)&_pragma=temp_store(MEMORY)"
	if readOnly {
		q += "&_pragma=query_only(1)"
	}
	return u.String() + "?" + q
}

func Open(dbPath string) (*DB, error) {
	w, err := sql.Open("sqlite", DSN(dbPath, false))
	if err != nil {
		return nil, fmt.Errorf("open write sqlite: %w", err)
	}
	w.SetMaxOpenConns(1)
	w.SetMaxIdleConns(1)
	if err := w.Ping(); err != nil {
		_ = w.Close()
		return nil, err
	}

	r := w
	if dbPath != ":memory:" {
		r, err = sql.Open("sqlite", DSN(dbPath, true))
		if err != nil {
			_ = w.Close()
			return nil, fmt.Errorf("open read sqlite: %w", err)
		}
		r.SetMaxOpenConns(4)
		r.SetMaxIdleConns(4)
		if err := r.Ping(); err != nil {
			_ = r.Close()
			_ = w.Close()
			return nil, err
		}
	}

	d := &DB{
		w:             w,
		r:             r,
		blocked:       make(map[string]bool),
		lids:          make(map[string]string),
		chatsByJID:    make(map[string]Chat),
		contactsByJID: make(map[string]Contact),
	}
	if err := d.migrate(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	if err := d.loadCaches(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	if d.r != nil && d.r != d.w {
		_ = d.r.Close()
	}
	if d.w != nil {
		return d.w.Close()
	}
	return nil
}

func (d *DB) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			phone TEXT NOT NULL DEFAULT '',
			lid TEXT NOT NULL DEFAULT '',
			is_group INTEGER NOT NULL DEFAULT 0,
			unread_count INTEGER NOT NULL DEFAULT 0,
			archived INTEGER NOT NULL DEFAULT 0,
			blocked INTEGER NOT NULL DEFAULT 0,
			last_message_at INTEGER NOT NULL DEFAULT 0,
			last_message_preview TEXT NOT NULL DEFAULT '',
			last_message_from_me INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_last_msg ON chats(last_message_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_unreplied ON chats(blocked, archived, last_message_from_me, last_message_at DESC);`,

		`CREATE TABLE IF NOT EXISTS messages (
			chat_jid TEXT NOT NULL,
			id TEXT NOT NULL,
			sender_jid TEXT NOT NULL DEFAULT '',
			sender_name TEXT NOT NULL DEFAULT '',
			from_me INTEGER NOT NULL DEFAULT 0,
			timestamp INTEGER NOT NULL,
			msg_type TEXT NOT NULL DEFAULT 'text',
			body TEXT NOT NULL DEFAULT '',
			media_caption TEXT NOT NULL DEFAULT '',
			media_mime TEXT NOT NULL DEFAULT '',
			media_filename TEXT NOT NULL DEFAULT '',
			media_meta TEXT NOT NULL DEFAULT '',
			transcript TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (chat_jid, id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_type_ts ON messages(msg_type, timestamp DESC);`,

		`CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
			sender_name,
			body,
			media_caption,
			transcript,
			content='messages',
			content_rowid='rowid',
			tokenize='unicode61'
		);`,
		`CREATE TRIGGER IF NOT EXISTS trg_messages_ai AFTER INSERT ON messages BEGIN
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.transcript);
		END;`,
		`CREATE TRIGGER IF NOT EXISTS trg_messages_ad AFTER DELETE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.transcript);
		END;`,
		`CREATE TRIGGER IF NOT EXISTS trg_messages_au AFTER UPDATE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.transcript);
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.transcript);
		END;`,

		`CREATE TABLE IF NOT EXISTS contacts (
			jid TEXT PRIMARY KEY,
			phone TEXT NOT NULL DEFAULT '',
			lid TEXT NOT NULL DEFAULT '',
			full_name TEXT NOT NULL DEFAULT '',
			push_name TEXT NOT NULL DEFAULT '',
			business_name TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_contacts_phone ON contacts(phone);`,
		`CREATE INDEX IF NOT EXISTS idx_contacts_lid ON contacts(lid);`,

		`CREATE TABLE IF NOT EXISTS lid_map (
			lid TEXT PRIMARY KEY,
			phone_jid TEXT NOT NULL,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
	}
	for _, s := range stmts {
		if _, err := d.w.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("migrate: %w\nSQL: %s", err, s)
		}
	}
	// Idempotent column migration for existing databases created before media_meta was added.
	if err := d.ensureColumn(ctx, "messages", "media_meta", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	return nil
}

func (d *DB) ensureColumn(ctx context.Context, table, column, colDef string) error {
	rows, err := d.w.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err == nil && name == column {
			return nil
		}
	}
	_, err = d.w.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, table, column, colDef))
	return err
}

func (d *DB) loadCaches(ctx context.Context) error {
	cRows, err := d.r.QueryContext(ctx, `
		SELECT jid, name, phone, lid, is_group, unread_count, archived, blocked, last_message_at, last_message_preview, last_message_from_me
		FROM chats
	`)
	if err != nil {
		return err
	}
	for cRows.Next() {
		var c Chat
		var isGroup, archived, blocked, fromMe int
		if err := cRows.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &c.UnreadCount, &archived, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe); err == nil && c.JID != "" {
			c.IsGroup, c.Archived, c.Blocked, c.LastMessageFromMe = isGroup != 0, archived != 0, blocked != 0, fromMe != 0
			d.chatsByJID[c.JID] = c
			if c.Blocked {
				d.blocked[c.JID] = true
			}
		}
	}
	_ = cRows.Close()

	ctRows, err := d.r.QueryContext(ctx, `SELECT jid, phone, lid, full_name, push_name, business_name FROM contacts`)
	if err != nil {
		return err
	}
	for ctRows.Next() {
		var ct Contact
		if err := ctRows.Scan(&ct.JID, &ct.Phone, &ct.LID, &ct.FullName, &ct.PushName, &ct.BusinessName); err == nil && ct.JID != "" {
			d.contactsByJID[ct.JID] = ct
		}
	}
	_ = ctRows.Close()

	lRows, err := d.r.QueryContext(ctx, `SELECT lid, phone_jid FROM lid_map`)
	if err != nil {
		return err
	}
	for lRows.Next() {
		var lid, pn string
		if err := lRows.Scan(&lid, &pn); err == nil && lid != "" && pn != "" {
			d.lids[lid] = pn
		}
	}
	return lRows.Close()
}

// ResolveLID resolves @lid JIDs in O(1) from the in-memory cache.
func (d *DB) ResolveLID(jid string) string {
	jid = strings.TrimSpace(jid)
	if !strings.HasSuffix(jid, "@lid") {
		return jid
	}
	d.mu.RLock()
	pn := d.lids[jid]
	d.mu.RUnlock()
	if pn != "" {
		return pn
	}
	return jid
}

// IsBlocked returns true in O(1) if the chat (or its resolved @lid) is blocked.
func (d *DB) IsBlocked(chatJID string) bool {
	resolved := d.ResolveLID(chatJID)
	d.mu.RLock()
	blk := d.blocked[resolved] || d.blocked[chatJID]
	d.mu.RUnlock()
	return blk
}

// ResolveChat resolves a JID, @lid, phone number, or fuzzy display name entirely in memory (<50us, 0 SQLite queries).
// Returns (exact, nil) when unambiguous, or (nil, topCandidates) when ambiguous, or (nil, nil) if not found.
func (d *DB) ResolveChat(input string) (*Chat, []Chat) {
	q := strings.TrimSpace(input)
	if q == "" {
		return nil, nil
	}
	resolved := d.ResolveLID(q)
	qLower := strings.ToLower(q)
	digits := stripNonDigits(q)

	d.mu.RLock()
	defer d.mu.RUnlock()

	// 1. Exact canonical JID match.
	if ch, ok := d.chatsByJID[resolved]; ok {
		cp := ch
		return &cp, nil
	}
	if ct, ok := d.contactsByJID[resolved]; ok {
		return &Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID, Blocked: d.blocked[ct.JID]}, nil
	}

	// Build unified non-blocked view across chats + contacts without a chat row.
	type entry struct {
		chat   Chat
		names  []string
		digits string
	}
	all := make([]entry, 0, len(d.chatsByJID)+len(d.contactsByJID))
	for jid, ch := range d.chatsByJID {
		if ch.Blocked || d.blocked[jid] {
			continue
		}
		names := []string{ch.Name}
		if ct, ok := d.contactsByJID[jid]; ok {
			names = append(names, ct.FullName, ct.PushName, ct.BusinessName)
			if ch.Name == "" {
				ch.Name = ct.DisplayName()
			}
		}
		all = append(all, entry{chat: ch, names: names, digits: firstNonEmptyStr(ch.Phone, stripNonDigits(jid))})
	}
	for jid, ct := range d.contactsByJID {
		if _, exists := d.chatsByJID[jid]; exists || d.blocked[jid] {
			continue
		}
		all = append(all, entry{
			chat:   Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID},
			names:  []string{ct.FullName, ct.PushName, ct.BusinessName},
			digits: firstNonEmptyStr(ct.Phone, stripNonDigits(jid)),
		})
	}

	// 2. Exact phone digits match (or unique 10+ digit suffix match).
	if len(digits) >= 7 && digits == stripNonDigits(q) || (strings.HasPrefix(q, "+") && len(digits) >= 7) {
		var phoneMatches []Chat
		for _, e := range all {
			if e.digits == digits || (len(digits) >= 10 && strings.HasSuffix(e.digits, digits)) || (len(e.digits) >= 10 && strings.HasSuffix(digits, e.digits)) {
				phoneMatches = append(phoneMatches, e.chat)
			}
		}
		if len(phoneMatches) == 1 {
			return &phoneMatches[0], nil
		}
		if len(phoneMatches) > 1 {
			sortChatsByRecency(phoneMatches)
			return nil, trimCandidates(phoneMatches, 5)
		}
		// Allow dialing a brand-new phone number directly if it looks like a full international E.164 number.
		if !strings.Contains(q, "@") && len(digits) >= 10 {
			newJID := digits + "@s.whatsapp.net"
			return &Chat{JID: newJID, Name: "+" + digits, Phone: digits}, nil
		}
	}

	// 3. Exact case-insensitive full name match.
	var exactNames []Chat
	for _, e := range all {
		for _, n := range e.names {
			if n != "" && strings.EqualFold(strings.TrimSpace(n), q) {
				exactNames = append(exactNames, e.chat)
				break
			}
		}
	}
	if len(exactNames) == 1 {
		return &exactNames[0], nil
	}
	if len(exactNames) > 1 {
		sortChatsByRecency(exactNames)
		return nil, trimCandidates(exactNames, 5)
	}

	// 4. Case-insensitive prefix or substring match.
	var prefixMatches, subMatches []Chat
	for _, e := range all {
		matchedPrefix, matchedSub := false, false
		for _, n := range e.names {
			nl := strings.ToLower(strings.TrimSpace(n))
			if nl == "" {
				continue
			}
			if strings.HasPrefix(nl, qLower) {
				matchedPrefix = true
				break
			}
			if strings.Contains(nl, qLower) {
				matchedSub = true
			}
		}
		if !matchedPrefix && !matchedSub && digits != "" && len(digits) >= 4 && strings.Contains(e.digits, digits) {
			matchedSub = true
		}
		if matchedPrefix {
			prefixMatches = append(prefixMatches, e.chat)
		} else if matchedSub {
			subMatches = append(subMatches, e.chat)
		}
	}

	if len(prefixMatches) == 1 && len(subMatches) == 0 {
		return &prefixMatches[0], nil
	}
	combined := append(prefixMatches, subMatches...)
	if len(combined) == 1 {
		return &combined[0], nil
	}
	if len(combined) > 1 {
		sortChatsByRecency(combined)
		return nil, trimCandidates(combined, 5)
	}
	return nil, nil
}

func sortChatsByRecency(chats []Chat) {
	sort.Slice(chats, func(i, j int) bool {
		return chats[i].LastMessageAt > chats[j].LastMessageAt
	})
}

func trimCandidates(chats []Chat, max int) []Chat {
	if len(chats) > max {
		return chats[:max]
	}
	return chats
}

func (d *DB) SetChatBlocked(ctx context.Context, jid string, blocked bool) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO chats(jid, blocked, updated_at) VALUES(?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET blocked = excluded.blocked, updated_at = excluded.updated_at
	`, resolved, boolInt(blocked), now)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if blocked {
		d.blocked[resolved] = true
	} else {
		delete(d.blocked, resolved)
	}
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.Blocked = blocked
		d.chatsByJID[resolved] = ch
	} else {
		d.chatsByJID[resolved] = Chat{JID: resolved, Blocked: blocked}
	}
	d.mu.Unlock()
	return nil
}

func (d *DB) UpsertLID(ctx context.Context, lid, phoneJID string) error {
	lid, phoneJID = strings.TrimSpace(lid), strings.TrimSpace(phoneJID)
	if lid == "" || phoneJID == "" {
		return nil
	}
	return d.UpsertBatch(ctx, Batch{LIDs: [][2]string{{lid, phoneJID}}})
}

func (d *DB) UpsertContact(ctx context.Context, c Contact) error {
	return d.UpsertBatch(ctx, Batch{Contacts: []Contact{c}})
}

func (d *DB) UpsertChats(ctx context.Context, chats []Chat) error {
	return d.UpsertBatch(ctx, Batch{Chats: chats})
}

func (d *DB) UpsertMessage(ctx context.Context, m Message) error {
	return d.UpsertBatch(ctx, Batch{Messages: []Message{m}})
}

// UpsertBatch applies LIDs, contacts, chats, and messages in ONE single SQLite transaction
// and keeps the in-memory directory cache synchronized.
func (d *DB) UpsertBatch(ctx context.Context, b Batch) error {
	if len(b.LIDs) == 0 && len(b.Contacts) == 0 && len(b.Chats) == 0 && len(b.Messages) == 0 {
		return nil
	}
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().Unix()

	if len(b.LIDs) > 0 {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO lid_map(lid, phone_jid, updated_at) VALUES(?, ?, ?)
			ON CONFLICT(lid) DO UPDATE SET phone_jid = excluded.phone_jid, updated_at = excluded.updated_at
		`)
		if err != nil {
			return err
		}
		for _, pair := range b.LIDs {
			lid, pn := strings.TrimSpace(pair[0]), strings.TrimSpace(pair[1])
			if lid != "" && pn != "" {
				if _, err := stmt.ExecContext(ctx, lid, pn, now); err != nil {
					_ = stmt.Close()
					return err
				}
			}
		}
		_ = stmt.Close()
	}

	if len(b.Contacts) > 0 {
		cStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO contacts(jid, phone, lid, full_name, push_name, business_name, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE contacts.phone END,
				lid = CASE WHEN excluded.lid != '' THEN excluded.lid ELSE contacts.lid END,
				full_name = CASE WHEN excluded.full_name != '' THEN excluded.full_name ELSE contacts.full_name END,
				push_name = CASE WHEN excluded.push_name != '' THEN excluded.push_name ELSE contacts.push_name END,
				business_name = CASE WHEN excluded.business_name != '' THEN excluded.business_name ELSE contacts.business_name END,
				updated_at = excluded.updated_at
		`)
		if err != nil {
			return err
		}
		nStmt, err := tx.PrepareContext(ctx, `
			UPDATE chats SET name = ?, updated_at = ?
			WHERE jid = ? AND is_group = 0 AND (name = '' OR name = jid OR name = phone OR name LIKE '%∙∙%' OR ? != '')
		`)
		if err != nil {
			_ = cStmt.Close()
			return err
		}
		for _, c := range b.Contacts {
			if strings.TrimSpace(c.JID) == "" {
				continue
			}
			if _, err := cStmt.ExecContext(ctx, c.JID, c.Phone, c.LID, c.FullName, c.PushName, c.BusinessName, now); err != nil {
				_ = cStmt.Close()
				_ = nStmt.Close()
				return err
			}
			if disp := c.DisplayName(); disp != "" && disp != c.JID {
				_, _ = nStmt.ExecContext(ctx, disp, now, c.JID, c.FullName)
			}
		}
		_ = cStmt.Close()
		_ = nStmt.Close()
	}

	if len(b.Chats) > 0 {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO chats(jid, name, phone, lid, is_group, unread_count, archived, last_message_at, last_message_preview, last_message_from_me, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				name = CASE WHEN excluded.name != '' THEN excluded.name ELSE chats.name END,
				phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE chats.phone END,
				lid = CASE WHEN excluded.lid != '' THEN excluded.lid ELSE chats.lid END,
				is_group = CASE WHEN excluded.is_group != 0 THEN excluded.is_group ELSE chats.is_group END,
				unread_count = CASE WHEN excluded.unread_count >= 0 THEN excluded.unread_count ELSE chats.unread_count END,
				archived = excluded.archived,
				last_message_at = CASE WHEN excluded.last_message_at > chats.last_message_at THEN excluded.last_message_at ELSE chats.last_message_at END,
				last_message_preview = CASE WHEN excluded.last_message_at >= chats.last_message_at AND excluded.last_message_preview != '' THEN excluded.last_message_preview ELSE chats.last_message_preview END,
				last_message_from_me = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_from_me ELSE chats.last_message_from_me END,
				updated_at = excluded.updated_at
		`)
		if err != nil {
			return err
		}
		for _, c := range b.Chats {
			if strings.TrimSpace(c.JID) == "" {
				continue
			}
			if _, err := stmt.ExecContext(ctx, c.JID, c.Name, c.Phone, c.LID, boolInt(c.IsGroup), c.UnreadCount, boolInt(c.Archived), c.LastMessageAt, c.LastMessageText, boolInt(c.LastMessageFromMe), now); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
	}

	latestByChat := make(map[string]Message, 32)
	if len(b.Messages) > 0 {
		mStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO messages(chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, media_meta, transcript, reply_to_id)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(chat_jid, id) DO UPDATE SET
				sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE messages.sender_name END,
				body = CASE WHEN excluded.body != '' THEN excluded.body ELSE messages.body END,
				media_caption = CASE WHEN excluded.media_caption != '' THEN excluded.media_caption ELSE messages.media_caption END,
				media_meta = CASE WHEN excluded.media_meta != '' THEN excluded.media_meta ELSE messages.media_meta END,
				transcript = CASE WHEN excluded.transcript != '' THEN excluded.transcript ELSE messages.transcript END
		`)
		if err != nil {
			return err
		}
		cStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO chats(jid, name, phone, is_group, last_message_at, last_message_preview, last_message_from_me, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				name = CASE WHEN chats.name = '' AND excluded.name != '' THEN excluded.name ELSE chats.name END,
				last_message_at = CASE WHEN excluded.last_message_at > chats.last_message_at THEN excluded.last_message_at ELSE chats.last_message_at END,
				last_message_preview = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_preview ELSE chats.last_message_preview END,
				last_message_from_me = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_from_me ELSE chats.last_message_from_me END,
				updated_at = excluded.updated_at
		`)
		if err != nil {
			_ = mStmt.Close()
			return err
		}
		for _, m := range b.Messages {
			if strings.TrimSpace(m.ChatJID) == "" || strings.TrimSpace(m.ID) == "" {
				continue
			}
			if _, err := mStmt.ExecContext(ctx, m.ChatJID, m.ID, m.SenderJID, m.SenderName, boolInt(m.FromMe),
				m.Timestamp, m.MsgType, m.Body, m.MediaCaption, m.MediaMime, m.MediaFilename, m.MediaMeta, m.Transcript, m.ReplyToID); err != nil {
				_ = mStmt.Close()
				_ = cStmt.Close()
				return err
			}
			if cur, ok := latestByChat[m.ChatJID]; !ok || m.Timestamp >= cur.Timestamp {
				latestByChat[m.ChatJID] = m
			}
		}
		for chatJID, m := range latestByChat {
			isGroup := strings.HasSuffix(chatJID, "@g.us")
			phone := phoneFromJID(chatJID)
			chatName := m.ChatName
			if chatName == "" && !isGroup && !m.FromMe && m.SenderName != "" {
				chatName = m.SenderName
			}
			if _, err := cStmt.ExecContext(ctx, chatJID, chatName, phone, boolInt(isGroup), m.Timestamp, messagePreview(m), boolInt(m.FromMe), now); err != nil {
				_ = mStmt.Close()
				_ = cStmt.Close()
				return err
			}
		}
		_ = mStmt.Close()
		_ = cStmt.Close()
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	// Update in-memory caches immediately.
	d.mu.Lock()
	for _, pair := range b.LIDs {
		if pair[0] != "" && pair[1] != "" {
			d.lids[pair[0]] = pair[1]
		}
	}
	for _, c := range b.Contacts {
		if strings.TrimSpace(c.JID) == "" {
			continue
		}
		cur := d.contactsByJID[c.JID]
		cur.JID = c.JID
		if c.Phone != "" {
			cur.Phone = c.Phone
		}
		if c.LID != "" {
			cur.LID = c.LID
		}
		if c.FullName != "" {
			cur.FullName = c.FullName
		}
		if c.PushName != "" {
			cur.PushName = c.PushName
		}
		if c.BusinessName != "" {
			cur.BusinessName = c.BusinessName
		}
		d.contactsByJID[c.JID] = cur
		if ch, ok := d.chatsByJID[c.JID]; ok && !ch.IsGroup && (ch.Name == "" || ch.Name == ch.JID || ch.Name == ch.Phone || strings.Contains(ch.Name, "∙∙") || cur.FullName != "") {
			if disp := cur.DisplayName(); disp != "" && disp != cur.JID {
				ch.Name = disp
				d.chatsByJID[c.JID] = ch
			}
		}
	}
	for _, c := range b.Chats {
		if strings.TrimSpace(c.JID) == "" {
			continue
		}
		cur := d.chatsByJID[c.JID]
		cur.JID = c.JID
		if c.Name != "" {
			cur.Name = c.Name
		}
		if c.Phone != "" {
			cur.Phone = c.Phone
		}
		if c.LID != "" {
			cur.LID = c.LID
		}
		if c.IsGroup {
			cur.IsGroup = true
		}
		if c.UnreadCount >= 0 {
			cur.UnreadCount = c.UnreadCount
		}
		cur.Archived = c.Archived
		if c.LastMessageAt > cur.LastMessageAt {
			cur.LastMessageAt = c.LastMessageAt
			if c.LastMessageText != "" {
				cur.LastMessageText = c.LastMessageText
			}
			cur.LastMessageFromMe = c.LastMessageFromMe
		}
		cur.Blocked = d.blocked[c.JID]
		d.chatsByJID[c.JID] = cur
	}
	for chatJID, m := range latestByChat {
		cur := d.chatsByJID[chatJID]
		cur.JID = chatJID
		cur.IsGroup = strings.HasSuffix(chatJID, "@g.us")
		if cur.Phone == "" {
			cur.Phone = phoneFromJID(chatJID)
		}
		if cur.Name == "" {
			if m.ChatName != "" {
				cur.Name = m.ChatName
			} else if !cur.IsGroup && !m.FromMe && m.SenderName != "" {
				cur.Name = m.SenderName
			}
		}
		if m.Timestamp >= cur.LastMessageAt {
			cur.LastMessageAt = m.Timestamp
			cur.LastMessageText = messagePreview(m)
			cur.LastMessageFromMe = m.FromMe
		}
		cur.Blocked = d.blocked[chatJID]
		d.chatsByJID[chatJID] = cur
	}
	d.mu.Unlock()
	return nil
}

func (d *DB) Stats(ctx context.Context) Stats {
	var st Stats
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats`).Scan(&st.Chats)
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages`).Scan(&st.Messages)
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM contacts`).Scan(&st.Contacts)
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats WHERE blocked = 1`).Scan(&st.BlockedChats)
	return st
}

func (d *DB) GetChat(ctx context.Context, jid string) (*Chat, error) {
	resolved := d.ResolveLID(jid)
	row := d.r.QueryRowContext(ctx, `
		SELECT jid, name, phone, lid, is_group, unread_count, archived, blocked, last_message_at, last_message_preview, last_message_from_me
		FROM chats WHERE jid = ? OR lid = ? LIMIT 1
	`, resolved, jid)
	var c Chat
	var isGroup, archived, blocked, fromMe int
	if err := row.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &c.UnreadCount, &archived, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	c.IsGroup, c.Archived, c.Blocked, c.LastMessageFromMe = isGroup != 0, archived != 0, blocked != 0, fromMe != 0
	return &c, nil
}

const resolvedSenderSQL = `
	CASE
		WHEN m.from_me = 1 THEN 'Me'
		WHEN COALESCE(ct.full_name, '') != '' THEN ct.full_name
		WHEN COALESCE(ct.business_name, '') != '' THEN ct.business_name
		WHEN COALESCE(ct.push_name, '') != '' THEN ct.push_name
		WHEN m.sender_name != '' AND m.sender_name NOT LIKE '%@%' THEN m.sender_name
		ELSE m.sender_jid
	END`

func (d *DB) GetMessage(ctx context.Context, chatJID, msgID string) (*Message, error) {
	resolved := d.ResolveLID(chatJID)
	row := d.r.QueryRowContext(ctx, `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, `+resolvedSenderSQL+`, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.media_meta, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		LEFT JOIN contacts ct ON ct.jid = m.sender_jid
		WHERE m.chat_jid = ? AND m.id = ? LIMIT 1
	`, resolved, msgID)
	var m Message
	var fromMe int
	if err := row.Scan(&m.ChatJID, &m.ChatName, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
		&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.MediaMeta, &m.Transcript, &m.ReplyToID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	m.FromMe = fromMe != 0
	return &m, nil
}

func (d *DB) ChatSummary(ctx context.Context, chatJID string) ChatSummary {
	resolved := d.ResolveLID(chatJID)
	var out ChatSummary
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(MIN(timestamp), 0), COALESCE(MAX(timestamp), 0) FROM messages WHERE chat_jid = ?`, resolved).
		Scan(&out.MessageCount, &out.FirstTS, &out.LastTS)
	d.mu.RLock()
	if ct, ok := d.contactsByJID[resolved]; ok {
		cp := ct
		out.Contact = &cp
	}
	d.mu.RUnlock()
	return out
}

func (d *DB) ListChats(ctx context.Context, f ListFilter) ([]Chat, error) {
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 30
	}
	var conds []string
	var args []any
	if !f.IncludeBlocked {
		conds = append(conds, "blocked = 0")
	}
	if f.OnlyGroups {
		conds = append(conds, "is_group = 1")
	}
	if f.OnlyDirect {
		conds = append(conds, "is_group = 0")
	}
	if f.OnlyUnreplied {
		conds = append(conds, "last_message_from_me = 0 AND last_message_at > 0 AND archived = 0")
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		like := "%" + q + "%"
		conds = append(conds, "(name LIKE ? OR phone LIKE ? OR jid LIKE ?)")
		args = append(args, like, like, like)
	}

	query := `SELECT jid, name, phone, lid, is_group, unread_count, archived, blocked, last_message_at, last_message_preview, last_message_from_me FROM chats`
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY last_message_at DESC LIMIT ?"
	args = append(args, f.Limit)

	rows, err := d.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Chat
	for rows.Next() {
		var c Chat
		var isGroup, archived, blocked, fromMe int
		if err := rows.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &c.UnreadCount, &archived, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe); err != nil {
			return nil, err
		}
		c.IsGroup, c.Archived, c.Blocked, c.LastMessageFromMe = isGroup != 0, archived != 0, blocked != 0, fromMe != 0
		out = append(out, c)
	}
	return out, rows.Err()
}

func (d *DB) BlockedChats(ctx context.Context) ([]Chat, error) {
	rows, err := d.r.QueryContext(ctx, `
		SELECT jid, name, phone, lid, is_group, unread_count, archived, blocked, last_message_at, last_message_preview, last_message_from_me
		FROM chats WHERE blocked = 1 ORDER BY updated_at DESC LIMIT 200
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Chat{}
	for rows.Next() {
		var c Chat
		var isGroup, archived, blocked, fromMe int
		if err := rows.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &c.UnreadCount, &archived, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe); err != nil {
			return nil, err
		}
		c.IsGroup, c.Archived, c.Blocked, c.LastMessageFromMe = isGroup != 0, archived != 0, blocked != 0, fromMe != 0
		out = append(out, c)
	}
	return out, rows.Err()
}

func (d *DB) ReadThread(ctx context.Context, chatJID string, limit int, afterTS, beforeTS int64) ([]Message, error) {
	if limit <= 0 || limit > 200 {
		limit = 30
	}
	resolved := d.ResolveLID(chatJID)
	args := []any{resolved}
	query := `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, ` + resolvedSenderSQL + `, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		LEFT JOIN contacts ct ON ct.jid = m.sender_jid
		WHERE m.chat_jid = ?
	`
	if afterTS > 0 {
		query += " AND m.timestamp >= ?"
		args = append(args, afterTS)
	}
	if beforeTS > 0 {
		query += " AND m.timestamp < ?"
		args = append(args, beforeTS)
	}
	query += " ORDER BY m.timestamp DESC LIMIT ?"
	args = append(args, limit)

	rev, err := d.scanMessages(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

// Brief aggregates WhatsApp stats, unreplied direct chats (with recent messages),
// active groups (with participants & recent messages), and recent media in one pass.
func (d *DB) Brief(ctx context.Context, hours int, onlyDirect bool, msgsPerChat, limit int) (BriefData, error) {
	if hours <= 0 || hours > 168 {
		hours = 24
	}
	if msgsPerChat < 0 || msgsPerChat > 10 {
		msgsPerChat = 3
	}
	if limit <= 0 || limit > 50 {
		limit = 15
	}
	now := time.Now().Unix()
	since := now - int64(hours)*3600

	out := BriefData{
		Stats:           d.Stats(ctx),
		UnrepliedDirect: []BriefChatItem{},
	}

	unreplied, err := d.ListChats(ctx, ListFilter{OnlyDirect: true, OnlyUnreplied: true, Limit: limit})
	if err != nil {
		return out, err
	}
	for _, ch := range unreplied {
		ch.LastMessageText = RedactOTP(ch.LastMessageText)
		item := BriefChatItem{Chat: ch}
		if ch.LastMessageAt > 0 && now > ch.LastMessageAt {
			item.WaitingMinutes = (now - ch.LastMessageAt) / 60
		}
		if msgsPerChat > 0 {
			if msgs, err := d.ReadThread(ctx, ch.JID, msgsPerChat, 0, 0); err == nil {
				for i := range msgs {
					redactMessage(&msgs[i])
				}
				item.RecentMessages = msgs
			}
		}
		out.UnrepliedDirect = append(out.UnrepliedDirect, item)
	}

	if !onlyDirect {
		groups, err := d.ListChats(ctx, ListFilter{OnlyGroups: true, Limit: limit})
		if err == nil {
			for _, g := range groups {
				if g.LastMessageAt < since {
					continue
				}
				g.LastMessageText = RedactOTP(g.LastMessageText)
				var cnt int
				_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE chat_jid = ? AND timestamp >= ?`, g.JID, since).Scan(&cnt)
				item := BriefChatItem{Chat: g, MessageCount: cnt}
				if msgsPerChat > 0 {
					if msgs, err := d.ReadThread(ctx, g.JID, msgsPerChat, since, 0); err == nil {
						seen := map[string]bool{}
						for i := range msgs {
							redactMessage(&msgs[i])
							name := msgs[i].SenderName
							if name == "" {
								name = msgs[i].SenderJID
							}
							if name != "" && !seen[name] {
								seen[name] = true
								item.Participants = append(item.Participants, name)
							}
						}
						item.RecentMessages = msgs
					}
				}
				out.ActiveGroups = append(out.ActiveGroups, item)
			}
		}
	}

	mediaRows, err := d.scanMessages(ctx, `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, `+resolvedSenderSQL+`, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		LEFT JOIN contacts ct ON ct.jid = m.sender_jid
		WHERE COALESCE(c.blocked, 0) = 0 AND m.timestamp >= ? AND m.msg_type IN ('voice_note', 'audio', 'document', 'image', 'video')
		ORDER BY m.timestamp DESC LIMIT 10
	`, since)
	if err == nil && len(mediaRows) > 0 {
		for i := range mediaRows {
			redactMessage(&mediaRows[i])
		}
		out.RecentMedia = mediaRows
	}
	return out, nil
}

// SearchMessages supports FTS5 text, chat/sender/type/date filters, AND optional surrounding context windows.
func (d *DB) SearchMessages(ctx context.Context, opt SearchOptions) ([]SearchHit, error) {
	q := strings.TrimSpace(opt.Query)
	if opt.Limit <= 0 || opt.Limit > 60 {
		opt.Limit = 15
	}
	if opt.ContextMessages < 0 {
		opt.ContextMessages = 0
	}
	if opt.ContextMessages > 5 {
		opt.ContextMessages = 5
	}

	var conds []string
	var args []any
	joinFTS := ""

	if q != "" {
		joinFTS = "JOIN messages_fts ON messages_fts.rowid = m.rowid"
		conds = append(conds, "messages_fts MATCH ?")
		args = append(args, sanitizeFTSQuery(q))
	}
	conds = append(conds, "COALESCE(c.blocked, 0) = 0")

	if opt.ChatJID != "" {
		conds = append(conds, "m.chat_jid = ?")
		args = append(args, d.ResolveLID(opt.ChatJID))
	}
	if sender := strings.TrimSpace(opt.Sender); sender != "" {
		like := "%" + sender + "%"
		conds = append(conds, "(m.sender_name LIKE ? OR m.sender_jid LIKE ? OR COALESCE(ct.full_name, '') LIKE ? OR COALESCE(ct.push_name, '') LIKE ? OR COALESCE(ct.business_name, '') LIKE ?)")
		args = append(args, like, like, like, like, like)
	}
	if mt := strings.ToLower(strings.TrimSpace(opt.MsgType)); mt != "" {
		if mt == "link" {
			conds = append(conds, "(m.body LIKE '%http://%' OR m.body LIKE '%https://%')")
		} else {
			conds = append(conds, "m.msg_type = ?")
			args = append(args, mt)
		}
	}
	if opt.AfterTS > 0 {
		conds = append(conds, "m.timestamp >= ?")
		args = append(args, opt.AfterTS)
	}
	if opt.BeforeTS > 0 {
		conds = append(conds, "m.timestamp < ?")
		args = append(args, opt.BeforeTS)
	}

	sqlStr := fmt.Sprintf(`
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, %s, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		%s
		LEFT JOIN chats c ON c.jid = m.chat_jid
		LEFT JOIN contacts ct ON ct.jid = m.sender_jid
		WHERE %s
		ORDER BY m.timestamp DESC LIMIT ?
	`, resolvedSenderSQL, joinFTS, strings.Join(conds, " AND "))
	argsWithLim := append(append([]any(nil), args...), opt.Limit)

	msgs, err := d.scanMessages(ctx, sqlStr, argsWithLim...)
	if err != nil && q != "" {
		// Fallback LIKE search if FTS query syntax rejects special characters.
		like := "%" + q + "%"
		conds[0] = "(m.body LIKE ? OR m.media_caption LIKE ? OR m.transcript LIKE ?)"
		likeArgs := append([]any{like, like, like}, args[1:]...)
		likeArgs = append(likeArgs, opt.Limit)
		fallbackSQL := fmt.Sprintf(`
			SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, %s, m.from_me, m.timestamp,
			       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
			FROM messages m
			LEFT JOIN chats c ON c.jid = m.chat_jid
			LEFT JOIN contacts ct ON ct.jid = m.sender_jid
			WHERE %s ORDER BY m.timestamp DESC LIMIT ?
		`, resolvedSenderSQL, strings.Join(conds, " AND "))
		msgs, err = d.scanMessages(ctx, fallbackSQL, likeArgs...)
	}
	if err != nil {
		return nil, err
	}

	hits := make([]SearchHit, 0, len(msgs))
	for i := range msgs {
		redactMessage(&msgs[i])
		hit := SearchHit{Message: msgs[i]}
		if opt.ContextMessages > 0 {
			before, _ := d.scanMessages(ctx, `
				SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, `+resolvedSenderSQL+`, m.from_me, m.timestamp,
				       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
				FROM messages m
				LEFT JOIN chats c ON c.jid = m.chat_jid
				LEFT JOIN contacts ct ON ct.jid = m.sender_jid
				WHERE m.chat_jid = ? AND (m.timestamp < ? OR (m.timestamp = ? AND m.id < ?))
				ORDER BY m.timestamp DESC, m.id DESC LIMIT ?
			`, msgs[i].ChatJID, msgs[i].Timestamp, msgs[i].Timestamp, msgs[i].ID, opt.ContextMessages)
			for l, r := 0, len(before)-1; l < r; l, r = l+1, r-1 {
				before[l], before[r] = before[r], before[l]
			}
			for j := range before {
				redactMessage(&before[j])
			}
			after, _ := d.scanMessages(ctx, `
				SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, `+resolvedSenderSQL+`, m.from_me, m.timestamp,
				       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
				FROM messages m
				LEFT JOIN chats c ON c.jid = m.chat_jid
				LEFT JOIN contacts ct ON ct.jid = m.sender_jid
				WHERE m.chat_jid = ? AND (m.timestamp > ? OR (m.timestamp = ? AND m.id > ?))
				ORDER BY m.timestamp ASC, m.id ASC LIMIT ?
			`, msgs[i].ChatJID, msgs[i].Timestamp, msgs[i].Timestamp, msgs[i].ID, opt.ContextMessages)
			for j := range after {
				redactMessage(&after[j])
			}
			hit.ContextBefore, hit.ContextAfter = before, after
		}
		hits = append(hits, hit)
	}
	return hits, nil
}

func (d *DB) ResolveContact(ctx context.Context, query string, limit int) ([]Contact, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 30 {
		limit = 10
	}
	digits := stripNonDigits(q)
	like := "%" + q + "%"
	phoneLike := "%" + digits + "%"
	if digits == "" {
		phoneLike = like
	}

	rows, err := d.r.QueryContext(ctx, `
		SELECT jid, phone, lid, full_name, push_name, business_name
		FROM contacts
		WHERE full_name LIKE ? OR push_name LIKE ? OR business_name LIKE ? OR phone LIKE ? OR jid LIKE ? OR lid LIKE ?
		ORDER BY (CASE WHEN full_name != '' THEN 0 ELSE 1 END), updated_at DESC
		LIMIT ?
	`, like, like, like, phoneLike, like, like, limit)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []Contact
	for rows.Next() {
		var c Contact
		if err := rows.Scan(&c.JID, &c.Phone, &c.LID, &c.FullName, &c.PushName, &c.BusinessName); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if d.IsBlocked(c.JID) {
			continue
		}
		seen[c.JID] = true
		out = append(out, c)
	}
	_ = rows.Close()

	cRows, err := d.r.QueryContext(ctx, `
		SELECT jid, phone, lid, name FROM chats
		WHERE (name LIKE ? OR phone LIKE ? OR jid LIKE ?) AND blocked = 0
		ORDER BY last_message_at DESC LIMIT ?
	`, like, phoneLike, like, limit)
	if err == nil {
		for cRows.Next() {
			var jid, phone, lid, name string
			if err := cRows.Scan(&jid, &phone, &lid, &name); err == nil && !seen[jid] && !d.IsBlocked(jid) {
				seen[jid] = true
				out = append(out, Contact{JID: jid, Phone: phone, LID: lid, FullName: name})
				if len(out) >= limit {
					break
				}
			}
		}
		_ = cRows.Close()
	}
	return out, nil
}

// ParseTimeSpec parses Unix seconds, RFC3339, YYYY-MM-DD, "today", "yesterday",
// or relative offsets like "24h", "7d", "2w", "30m".
func ParseTimeSpec(spec string, now time.Time) (int64, error) {
	s := strings.TrimSpace(strings.ToLower(spec))
	if s == "" {
		return 0, nil
	}
	if ts, err := strconv.ParseInt(s, 10, 64); err == nil && ts > 0 {
		return ts, nil
	}
	switch s {
	case "now":
		return now.Unix(), nil
	case "today":
		y, m, d := now.Date()
		return time.Date(y, m, d, 0, 0, 0, 0, now.Location()).Unix(), nil
	case "yesterday":
		y, m, d := now.AddDate(0, 0, -1).Date()
		return time.Date(y, m, d, 0, 0, 0, 0, now.Location()).Unix(), nil
	}
	if strings.HasSuffix(s, "d") {
		if days, err := strconv.Atoi(strings.TrimSuffix(s, "d")); err == nil && days >= 0 {
			return now.Add(-time.Duration(days) * 24 * time.Hour).Unix(), nil
		}
	}
	if strings.HasSuffix(s, "w") {
		if weeks, err := strconv.Atoi(strings.TrimSuffix(s, "w")); err == nil && weeks >= 0 {
			return now.Add(-time.Duration(weeks) * 7 * 24 * time.Hour).Unix(), nil
		}
	}
	if dur, err := time.ParseDuration(s); err == nil && dur >= 0 {
		return now.Add(-dur).Unix(), nil
	}
	if t, err := time.Parse(time.RFC3339, strings.TrimSpace(spec)); err == nil {
		return t.Unix(), nil
	}
	if t, err := time.ParseInLocation("2006-01-02", s, now.Location()); err == nil {
		return t.Unix(), nil
	}
	return 0, fmt.Errorf("invalid time %q (use e.g. 24h, 7d, today, yesterday, 2026-11-30, or RFC3339)", spec)
}

func (d *DB) scanMessages(ctx context.Context, query string, args ...any) ([]Message, error) {
	rows, err := d.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		var fromMe int
		if err := rows.Scan(&m.ChatJID, &m.ChatName, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
			&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID); err != nil {
			return nil, err
		}
		m.FromMe = fromMe != 0
		out = append(out, m)
	}
	return out, rows.Err()
}

func redactMessage(m *Message) {
	m.Body = RedactOTP(m.Body)
	m.MediaCaption = RedactOTP(m.MediaCaption)
	m.Transcript = RedactOTP(m.Transcript)
}

func (c Contact) DisplayName() string {
	switch {
	case c.FullName != "":
		return c.FullName
	case c.BusinessName != "":
		return c.BusinessName
	case c.PushName != "":
		return c.PushName
	case c.Phone != "":
		return "+" + c.Phone
	default:
		return c.JID
	}
}

func messagePreview(m Message) string {
	text := m.Body
	if text == "" {
		text = m.MediaCaption
	}
	if text == "" && m.Transcript != "" {
		text = "[Voice] " + m.Transcript
	}
	if text == "" {
		text = fmt.Sprintf("[%s]", m.MsgType)
	}
	text = strings.ReplaceAll(strings.TrimSpace(text), "\n", " ")
	runes := []rune(text)
	if len(runes) > 140 {
		return string(runes[:140]) + "..."
	}
	return text
}

func sanitizeFTSQuery(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return `""`
	}
	quoted := make([]string, 0, len(fields))
	for _, f := range fields {
		quoted = append(quoted, `"`+strings.ReplaceAll(f, `"`, `""`)+`"`)
	}
	return strings.Join(quoted, " ")
}

func stripNonDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func phoneFromJID(jid string) string {
	if strings.HasSuffix(jid, "@s.whatsapp.net") {
		return strings.Split(jid, "@")[0]
	}
	return ""
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

var (
	otpKeywordRe = regexp.MustCompile(`(?i)\b(otp|one[- ]time|verification|verify|passcode|login code|security code|auth(?:entication)? code|2fa|cvv|mpin|pin code)\b`)
	otpDigitsRe  = regexp.MustCompile(`\b(?:[A-Za-z]{1,2}-)?\d{4,8}\b`)
)

// RedactOTP scrubs OTPs, 2FA codes, and auth pins before returning text to an LLM.
func RedactOTP(s string) string {
	if s == "" || !otpKeywordRe.MatchString(s) {
		return s
	}
	return otpDigitsRe.ReplaceAllString(s, "[REDACTED_OTP]")
}
