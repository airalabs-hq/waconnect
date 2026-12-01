package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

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

func (s *Store) UpsertLIDMapping(ctx context.Context, lid, phoneJID string) error {
	lid = strings.TrimSpace(lid)
	phoneJID = strings.TrimSpace(phoneJID)
	if lid == "" || phoneJID == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO lid_map(lid, phone_jid, updated_at) VALUES(?, ?, ?)
		ON CONFLICT(lid) DO UPDATE SET phone_jid = excluded.phone_jid, updated_at = excluded.updated_at
	`, lid, phoneJID, now)
	return err
}

func (s *Store) ResolveLID(ctx context.Context, jid string) string {
	if !strings.HasSuffix(jid, "@lid") {
		return jid
	}
	var phoneJID string
	if err := s.db.QueryRowContext(ctx, `SELECT phone_jid FROM lid_map WHERE lid = ?`, jid).Scan(&phoneJID); err == nil && phoneJID != "" {
		return phoneJID
	}
	return jid
}

func (s *Store) UpsertContact(ctx context.Context, c Contact) error {
	if strings.TrimSpace(c.JID) == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO contacts(jid, phone, lid, full_name, push_name, business_name, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE contacts.phone END,
			lid = CASE WHEN excluded.lid != '' THEN excluded.lid ELSE contacts.lid END,
			full_name = CASE WHEN excluded.full_name != '' THEN excluded.full_name ELSE contacts.full_name END,
			push_name = CASE WHEN excluded.push_name != '' THEN excluded.push_name ELSE contacts.push_name END,
			business_name = CASE WHEN excluded.business_name != '' THEN excluded.business_name ELSE contacts.business_name END,
			updated_at = excluded.updated_at
	`, c.JID, c.Phone, c.LID, c.FullName, c.PushName, c.BusinessName, now)
	if err == nil && c.LID != "" && strings.HasSuffix(c.JID, "@s.whatsapp.net") {
		_ = s.UpsertLIDMapping(ctx, c.LID, c.JID)
	}
	// Propagate contact display name to chat if chat name is currently empty or raw JID/phone.
	if err == nil && c.DisplayName() != "" && c.DisplayName() != c.JID {
		_, _ = s.db.ExecContext(ctx, `
			UPDATE chats SET name = ?, updated_at = ?
			WHERE jid = ? AND (name = '' OR name = jid OR name = phone)
		`, c.DisplayName(), now, c.JID)
	}
	return err
}

func (s *Store) UpsertChat(ctx context.Context, c Chat) error {
	if strings.TrimSpace(c.JID) == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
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
	`, c.JID, c.Name, c.Phone, c.LID, boolInt(c.IsGroup), c.UnreadCount, boolInt(c.Archived), c.LastMessageAt, c.LastMessageText, boolInt(c.LastMessageFromMe), now)
	return err
}

func (s *Store) SetChatBlocked(ctx context.Context, jid string, blocked bool) error {
	_, err := s.db.ExecContext(ctx, `UPDATE chats SET blocked = ?, updated_at = ? WHERE jid = ?`, boolInt(blocked), time.Now().Unix(), jid)
	return err
}

func (s *Store) GetChat(ctx context.Context, jid string) (*Chat, error) {
	resolved := s.ResolveLID(ctx, jid)
	row := s.db.QueryRowContext(ctx, `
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
	c.IsGroup = isGroup != 0
	c.Archived = archived != 0
	c.Blocked = blocked != 0
	c.LastMessageFromMe = fromMe != 0
	return &c, nil
}

func (s *Store) UpsertMessage(ctx context.Context, m Message) error {
	if strings.TrimSpace(m.ChatJID) == "" || strings.TrimSpace(m.ID) == "" {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO messages(chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, id) DO UPDATE SET
			sender_name = CASE WHEN excluded.sender_name != '' THEN excluded.sender_name ELSE messages.sender_name END,
			body = CASE WHEN excluded.body != '' THEN excluded.body ELSE messages.body END,
			media_caption = CASE WHEN excluded.media_caption != '' THEN excluded.media_caption ELSE messages.media_caption END,
			transcript = CASE WHEN excluded.transcript != '' THEN excluded.transcript ELSE messages.transcript END
	`, m.ChatJID, m.ID, m.SenderJID, m.SenderName, boolInt(m.FromMe), m.Timestamp, m.MsgType, m.Body, m.MediaCaption, m.MediaMime, m.MediaFilename, m.Transcript, m.ReplyToID)
	if err != nil {
		return err
	}

	// Keep FTS5 index synchronized.
	_, _ = tx.ExecContext(ctx, `DELETE FROM messages_fts WHERE chat_jid = ? AND msg_id = ?`, m.ChatJID, m.ID)
	if m.Body != "" || m.MediaCaption != "" || m.Transcript != "" || m.SenderName != "" {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO messages_fts(chat_jid, msg_id, sender_name, body, media_caption, transcript)
			VALUES(?, ?, ?, ?, ?, ?)
		`, m.ChatJID, m.ID, m.SenderName, m.Body, m.MediaCaption, m.Transcript); err != nil {
			return err
		}
	}

	preview := messagePreview(m)
	isGroup := strings.HasSuffix(m.ChatJID, "@g.us")
	phone := ""
	if strings.HasSuffix(m.ChatJID, "@s.whatsapp.net") {
		phone = strings.Split(m.ChatJID, "@")[0]
	}
	chatName := m.ChatName
	if chatName == "" && !isGroup && !m.FromMe && m.SenderName != "" {
		chatName = m.SenderName
	}

	now := time.Now().Unix()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO chats(jid, name, phone, is_group, last_message_at, last_message_preview, last_message_from_me, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			name = CASE WHEN chats.name = '' AND excluded.name != '' THEN excluded.name ELSE chats.name END,
			last_message_at = CASE WHEN excluded.last_message_at > chats.last_message_at THEN excluded.last_message_at ELSE chats.last_message_at END,
			last_message_preview = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_preview ELSE chats.last_message_preview END,
			last_message_from_me = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_from_me ELSE chats.last_message_from_me END,
			updated_at = excluded.updated_at
	`, m.ChatJID, chatName, phone, boolInt(isGroup), m.Timestamp, preview, boolInt(m.FromMe), now)
	if err != nil {
		return err
	}

	return tx.Commit()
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

type ListChatsFilter struct {
	Query          string
	OnlyGroups     bool
	OnlyDirect     bool
	OnlyUnreplied  bool
	IncludeBlocked bool
	Limit          int
}

func (s *Store) ListChats(ctx context.Context, f ListChatsFilter) ([]Chat, error) {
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

	rows, err := s.db.QueryContext(ctx, query, args...)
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
		c.IsGroup = isGroup != 0
		c.Archived = archived != 0
		c.Blocked = blocked != 0
		c.LastMessageFromMe = fromMe != 0
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) ReadThread(ctx context.Context, chatJID string, limit int, beforeTS int64) ([]Message, error) {
	if limit <= 0 || limit > 200 {
		limit = 30
	}
	resolved := s.ResolveLID(ctx, chatJID)
	args := []any{resolved}
	query := `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		WHERE m.chat_jid = ?
	`
	if beforeTS > 0 {
		query += " AND m.timestamp < ?"
		args = append(args, beforeTS)
	}
	query += " ORDER BY m.timestamp DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rev []Message
	for rows.Next() {
		var m Message
		var fromMe int
		if err := rows.Scan(&m.ChatJID, &m.ChatName, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
			&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID); err != nil {
			return nil, err
		}
		m.FromMe = fromMe != 0
		rev = append(rev, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Return chronological order (oldest -> newest) for clean LLM reading.
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

func (s *Store) ReadThreadSince(ctx context.Context, chatJID string, sinceTS int64, limit int) ([]Message, error) {
	if limit <= 0 || limit > 300 {
		limit = 100
	}
	resolved := s.ResolveLID(ctx, chatJID)
	rows, err := s.db.QueryContext(ctx, `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		WHERE m.chat_jid = ? AND m.timestamp >= ?
		ORDER BY m.timestamp ASC LIMIT ?
	`, resolved, sinceTS, limit)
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

func (s *Store) SearchMessages(ctx context.Context, query, chatJID string, limit int) ([]Message, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 25
	}

	ftsQuery := sanitizeFTSQuery(query)
	var rows *sql.Rows
	var err error
	if chatJID != "" {
		resolved := s.ResolveLID(ctx, chatJID)
		rows, err = s.db.QueryContext(ctx, `
			SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
			       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
			FROM messages_fts f
			JOIN messages m ON m.chat_jid = f.chat_jid AND m.id = f.msg_id
			LEFT JOIN chats c ON c.jid = m.chat_jid
			WHERE messages_fts MATCH ? AND m.chat_jid = ? AND COALESCE(c.blocked, 0) = 0
			ORDER BY m.timestamp DESC LIMIT ?
		`, ftsQuery, resolved, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
			       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
			FROM messages_fts f
			JOIN messages m ON m.chat_jid = f.chat_jid AND m.id = f.msg_id
			LEFT JOIN chats c ON c.jid = m.chat_jid
			WHERE messages_fts MATCH ? AND COALESCE(c.blocked, 0) = 0
			ORDER BY m.timestamp DESC LIMIT ?
		`, ftsQuery, limit)
	}
	if err != nil {
		// Fallback to LIKE search if user query contains punctuation FTS5 dislikes.
		return s.searchMessagesLike(ctx, query, chatJID, limit)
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

func (s *Store) searchMessagesLike(ctx context.Context, query, chatJID string, limit int) ([]Message, error) {
	like := "%" + query + "%"
	args := []any{like, like, like}
	q := `
		SELECT m.chat_jid, COALESCE(c.name, ''), m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id
		FROM messages m
		LEFT JOIN chats c ON c.jid = m.chat_jid
		WHERE (m.body LIKE ? OR m.media_caption LIKE ? OR m.transcript LIKE ?) AND COALESCE(c.blocked, 0) = 0
	`
	if chatJID != "" {
		q += " AND m.chat_jid = ?"
		args = append(args, s.ResolveLID(ctx, chatJID))
	}
	q += " ORDER BY m.timestamp DESC LIMIT ?"
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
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

func sanitizeFTSQuery(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return `""`
	}
	quoted := make([]string, 0, len(fields))
	for _, f := range fields {
		clean := strings.ReplaceAll(f, `"`, `""`)
		quoted = append(quoted, `"`+clean+`"`)
	}
	return strings.Join(quoted, " ")
}

func (s *Store) ResolveContact(ctx context.Context, query string, limit int) ([]Contact, error) {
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

	rows, err := s.db.QueryContext(ctx, `
		SELECT jid, phone, lid, full_name, push_name, business_name
		FROM contacts
		WHERE full_name LIKE ? OR push_name LIKE ? OR business_name LIKE ? OR phone LIKE ? OR jid LIKE ? OR lid LIKE ?
		ORDER BY (CASE WHEN full_name != '' THEN 0 ELSE 1 END), updated_at DESC
		LIMIT ?
	`, like, like, like, phoneLike, like, like, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen := map[string]bool{}
	var out []Contact
	for rows.Next() {
		var c Contact
		if err := rows.Scan(&c.JID, &c.Phone, &c.LID, &c.FullName, &c.PushName, &c.BusinessName); err != nil {
			return nil, err
		}
		seen[c.JID] = true
		out = append(out, c)
	}
	_ = rows.Close()

	// Also match chats (e.g. group names or direct chats without a contacts table row yet).
	chatRows, err := s.db.QueryContext(ctx, `
		SELECT jid, phone, lid, name FROM chats
		WHERE (name LIKE ? OR phone LIKE ? OR jid LIKE ?) AND blocked = 0
		ORDER BY last_message_at DESC LIMIT ?
	`, like, phoneLike, like, limit)
	if err == nil {
		defer chatRows.Close()
		for chatRows.Next() {
			var jid, phone, lid, name string
			if err := chatRows.Scan(&jid, &phone, &lid, &name); err == nil && !seen[jid] {
				seen[jid] = true
				out = append(out, Contact{JID: jid, Phone: phone, LID: lid, FullName: name})
				if len(out) >= limit {
					break
				}
			}
		}
	}
	return out, nil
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

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
