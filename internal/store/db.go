package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"

	_ "modernc.org/sqlite"
)

// Store wraps the local pure-Go SQLite database for messages, contacts, agents, drafts, and audit logs.
type Store struct {
	db *sql.DB
}

func Open(dbPath string) (*Store, error) {
	dsn := SQLiteDSN(dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	// Single open connection eliminates SQLITE_BUSY write contention in modernc.org/sqlite.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}

	s := &Store{db: db}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite: %w", err)
	}
	return s, nil
}

// SQLiteDSN constructs a modernc.org/sqlite DSN with foreign keys, WAL, and busy timeout.
func SQLiteDSN(dbPath string) string {
	if dbPath == ":memory:" {
		return "file::memory:?cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	}
	abs, err := filepath.Abs(dbPath)
	if err != nil {
		abs = dbPath
	}
	u := url.URL{Scheme: "file", Path: abs}
	return u.String() + "?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) DB() *sql.DB { return s.db }

func (s *Store) migrate(ctx context.Context) error {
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
			transcript TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (chat_jid, id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC);`,

		`CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
			chat_jid UNINDEXED,
			msg_id UNINDEXED,
			sender_name,
			body,
			media_caption,
			transcript,
			tokenize='unicode61'
		);`,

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
		`CREATE INDEX IF NOT EXISTS idx_lid_map_phone ON lid_map(phone_jid);`,

		`CREATE TABLE IF NOT EXISTS agents (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL UNIQUE,
			agent_type TEXT NOT NULL DEFAULT 'generic',
			token_hash TEXT NOT NULL UNIQUE,
			token_prefix TEXT NOT NULL DEFAULT '',
			mode TEXT NOT NULL DEFAULT 'read_send',
			allowlist_json TEXT NOT NULL DEFAULT '[]',
			blocklist_json TEXT NOT NULL DEFAULT '[]',
			redact_otp INTEGER NOT NULL DEFAULT 1,
			max_sends_per_hour INTEGER NOT NULL DEFAULT 15,
			created_at INTEGER NOT NULL,
			last_seen_at INTEGER NOT NULL DEFAULT 0,
			revoked_at INTEGER NOT NULL DEFAULT 0
		);`,

		`CREATE TABLE IF NOT EXISTS audit_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			agent_id TEXT NOT NULL DEFAULT '',
			agent_name TEXT NOT NULL DEFAULT '',
			tool TEXT NOT NULL,
			chat_jid TEXT NOT NULL DEFAULT '',
			summary TEXT NOT NULL DEFAULT '',
			allowed INTEGER NOT NULL DEFAULT 1,
			created_at INTEGER NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_log(created_at DESC);`,

		`CREATE TABLE IF NOT EXISTS settings (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL
		);`,
	}

	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec migration: %w\nSQL: %s", err, stmt)
		}
	}
	return nil
}

// Stats returns quick counts for status/overview responses.
type Stats struct {
	Chats        int `json:"chats"`
	Messages     int `json:"messages"`
	Contacts     int `json:"contacts"`
	Agents       int `json:"agents"`
	BlockedChats int `json:"blocked_chats"`
}

func (s *Store) GetStats(ctx context.Context) (Stats, error) {
	var st Stats
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats`).Scan(&st.Chats)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages`).Scan(&st.Messages)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM contacts`).Scan(&st.Contacts)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM agents WHERE revoked_at = 0`).Scan(&st.Agents)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats WHERE blocked = 1`).Scan(&st.BlockedChats)
	return st, nil
}
