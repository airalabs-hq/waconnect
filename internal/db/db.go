package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"
	_ "modernc.org/sqlite"
)

type dirEntry struct {
	chat       Chat
	hasChat    bool
	jidLower   string
	namesLower []string
	tokens     []string
	digits     string
}

// DB wraps a WAL SQLite database with split write/read pools, FTS5 triggers,
// cached prepared read statements, and a pre-built zero-alloc in-memory directory index.
type DB struct {
	w               *sql.DB // single-writer pool (MaxOpenConns=1)
	r               *sql.DB // concurrent read pool (query_only=1 on file DBs)
	readOnly        bool
	hasEphemeralCol bool

	stmtReadThread      *sql.Stmt
	stmtReadThreadAfter *sql.Stmt
	stmtCtxBefore       *sql.Stmt
	stmtCtxAfter        *sql.Stmt
	stmtCountMessages   *sql.Stmt
	stmtChatSummary     *sql.Stmt
	stmtRecentMedia     *sql.Stmt

	mu                 sync.RWMutex
	fwStampMu          sync.Mutex
	fwStampPath        string
	lastFWStamp        string
	lastFWModNano      int64
	lastFWSize         int64
	lastFWInfo         os.FileInfo
	lastFWStatNano     atomic.Int64
	totalMsgs          atomic.Int64
	fwMode             string
	blocked            map[string]bool
	allowed            map[string]bool
	lids               map[string]string
	chatsByJID         map[string]Chat
	contactsByJID      map[string]Contact
	msgCounts          map[string]int
	chatsWithReactions map[string]bool
	dirIndex           []dirEntry
	dirPosByJID        map[string]int
	dirExactName       map[string][]int
}

type Chat struct {
	JID                 string `json:"jid"`
	Name                string `json:"name"`
	Phone               string `json:"phone,omitempty"`
	LID                 string `json:"lid,omitempty"`
	IsGroup             bool   `json:"is_group"`
	IsBusiness          bool   `json:"is_business,omitempty"`
	UnreadCount         int    `json:"unread_count"`
	Archived            bool   `json:"archived"`
	ArchivedSet         bool   `json:"-"`
	Pinned              bool   `json:"pinned,omitempty"`
	MutedUntil          int64  `json:"muted_until,omitempty"`
	Blocked             bool   `json:"blocked"`
	LastMessageAt       int64  `json:"last_message_at"`
	LastMessageText     string `json:"last_message_preview"`
	LastMessageFromMe   bool   `json:"last_message_from_me"`
	EphemeralExpiration uint32 `json:"ephemeral_expiration,omitempty"`
}

type Message struct {
	ChatJID         string `json:"chat_jid"`
	ChatName        string `json:"chat_name,omitempty"`
	ID              string `json:"id"`
	SenderJID       string `json:"sender_jid"`
	SenderName      string `json:"sender_name"`
	FromMe          bool   `json:"from_me"`
	Timestamp       int64  `json:"timestamp"`
	MsgType         string `json:"msg_type"`
	Body            string `json:"body"`
	MediaCaption    string `json:"media_caption,omitempty"`
	MediaMime       string `json:"media_mime,omitempty"`
	MediaFilename   string `json:"media_filename,omitempty"`
	MediaDirectPath string `json:"-"`
	MediaKey        []byte `json:"-"`
	MediaEncSHA256  []byte `json:"-"`
	MediaSHA256     []byte `json:"-"`
	MediaFileLength uint64 `json:"media_file_length,omitempty"`
	Transcript      string `json:"transcript,omitempty"`
	ReplyToID       string `json:"reply_to_id,omitempty"`
	ReplySender     string `json:"reply_sender,omitempty"`
	ReplyPreview    string `json:"reply_preview,omitempty"`
	Edited          bool   `json:"edited,omitempty"`
	OriginalBody    string `json:"original_body,omitempty"`
	Starred         bool   `json:"starred,omitempty"`
	ReceiptStatus   string `json:"receipt_status,omitempty"`
	PinnedUntil     int64  `json:"pinned_until,omitempty"`
	Kept            bool   `json:"kept,omitempty"`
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

type Poll struct {
	ChatJID    string   `json:"chat_jid"`
	MsgID      string   `json:"msg_id"`
	Question   string   `json:"question"`
	Options    []string `json:"options"`
	MaxChoices int      `json:"max_choices"`
	CreatorJID string   `json:"creator_jid,omitempty"`
}

type PollVote struct {
	ChatJID   string   `json:"chat_jid"`
	PollMsgID string   `json:"poll_msg_id"`
	VoterJID  string   `json:"voter_jid"`
	VoterName string   `json:"voter_name,omitempty"`
	Selected  []string `json:"selected"`
	UpdatedAt int64    `json:"updated_at"`
}

type PollTally struct {
	Option string   `json:"option"`
	Count  int      `json:"count"`
	Voters []string `json:"voters,omitempty"`
}

type Reaction struct {
	ChatJID     string `json:"chat_jid"`
	TargetMsgID string `json:"target_msg_id"`
	SenderJID   string `json:"sender_jid"`
	SenderName  string `json:"sender_name,omitempty"`
	Emoji       string `json:"emoji"`
	Timestamp   int64  `json:"timestamp"`
}

type ReactionTally struct {
	Emoji   string   `json:"emoji"`
	Count   int      `json:"count"`
	Senders []string `json:"senders,omitempty"`
}

type Label struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Color     int32  `json:"color"`
	Deleted   bool   `json:"deleted,omitempty"`
	ChatCount int    `json:"chat_count,omitempty"`
}

type StatusUpdate struct {
	ID              string `json:"id"`
	SenderJID       string `json:"sender_jid"`
	SenderName      string `json:"sender_name"`
	FromMe          bool   `json:"from_me"`
	Timestamp       int64  `json:"timestamp"`
	MsgType         string `json:"msg_type"`
	Body            string `json:"body"`
	MediaCaption    string `json:"media_caption,omitempty"`
	MediaMime       string `json:"media_mime,omitempty"`
	MediaDirectPath string `json:"-"`
	MediaKey        []byte `json:"-"`
	MediaEncSHA256  []byte `json:"-"`
	MediaSHA256     []byte `json:"-"`
	MediaFileLength uint64 `json:"media_file_length,omitempty"`
}

type ScheduledMessage struct {
	ID        string `json:"id"`
	ChatJID   string `json:"chat_jid"`
	ChatName  string `json:"chat_name,omitempty"`
	Body      string `json:"body,omitempty"`
	FilePath  string `json:"file_path,omitempty"`
	Caption   string `json:"caption,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	ReplyToID string `json:"reply_to_id,omitempty"`
	SendAt    int64  `json:"send_at"`
	Status    string `json:"status"`
	SentMsgID string `json:"sent_msg_id,omitempty"`
	ErrorText string `json:"error_text,omitempty"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
}

type Batch struct {
	LIDs            [][2]string
	Contacts        []Contact
	Chats           []Chat
	Messages        []Message
	Polls           []Poll
	PollVotes       []PollVote
	Reactions       []Reaction
	IncrementUnread bool
}

type ListFilter struct {
	Query          string
	Label          string
	OnlyGroups     bool
	OnlyDirect     bool
	OnlyUnreplied  bool
	OnlyUnread     bool
	OnlyMuted      bool
	OnlyPinned     bool
	OnlyBusiness   bool
	Archived       *bool
	OnlyNonEmpty   bool
	IncludeBlocked bool
	AfterTS        int64
	Offset         int
	Limit          int
}

type SearchOptions struct {
	Query           string
	ChatJID         string
	Sender          string
	MsgType         string
	StarredOnly     bool
	FromMe          *bool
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

// FormatSQLiteFileURI converts a local filesystem path (POSIX or Windows) into a
// valid SQLite file: URI per https://www.sqlite.org/uri.html.
func FormatSQLiteFileURI(abs string) string {
	slash := strings.ReplaceAll(abs, `\`, "/")
	if strings.HasPrefix(slash, "//") {
		rest := strings.TrimPrefix(slash, "//")
		if idx := strings.IndexByte(rest, '/'); idx > 0 {
			u := url.URL{Scheme: "file", Host: rest[:idx], Path: rest[idx:]}
			return u.String()
		}
	}
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	u := url.URL{Scheme: "file", Path: slash}
	return u.String()
}

// DSN constructs a modernc.org/sqlite DSN tuned for WAL speed and safe concurrency.
func DSN(dbPath string, readOnly bool) string {
	if dbPath == ":memory:" {
		if !readOnly {
			return "file::memory:?cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_txlock=immediate"
		}
		return "file::memory:?cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	}
	abs, err := filepath.Abs(dbPath)
	if err != nil {
		abs = dbPath
	}
	uri := FormatSQLiteFileURI(abs)
	if readOnly {
		return uri + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-16000)&_pragma=temp_store(MEMORY)&_pragma=mmap_size(67108864)&_pragma=query_only(1)"
	}
	return uri + "?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=cache_size(-16000)&_pragma=temp_store(MEMORY)&_pragma=mmap_size(67108864)&_txlock=immediate"
}

// BackupDSN constructs a modernc.org/sqlite DSN safe for live VACUUM INTO backups
// without query_only(1) or journal_mode(WAL) mutation.
func BackupDSN(dbPath string) string {
	if dbPath == ":memory:" {
		return "file::memory:?cache=shared&_pragma=busy_timeout(5000)"
	}
	abs, err := filepath.Abs(dbPath)
	if err != nil {
		abs = dbPath
	}
	return FormatSQLiteFileURI(abs) + "?_pragma=busy_timeout(5000)"
}

// ChmodSQLiteFiles locks down a SQLite database file and its WAL/SHM sidecars
// to owner-only (0600) permissions. No-op for in-memory databases or missing files.
func ChmodSQLiteFiles(dbPath string) {
	if dbPath == "" || dbPath == ":memory:" {
		return
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		p := dbPath + suffix
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() {
			_ = os.Chmod(p, 0o600)
		}
	}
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

	fwStampPath := ""
	lastFWStamp := ""
	if dbPath != ":memory:" {
		if abs, aErr := filepath.Abs(dbPath); aErr == nil {
			fwStampPath = abs + ".fw"
		} else {
			fwStampPath = dbPath + ".fw"
		}
		if raw, rErr := os.ReadFile(fwStampPath); rErr == nil {
			lastFWStamp = string(raw)
		}
	}

	d := &DB{
		w:                  w,
		r:                  r,
		hasEphemeralCol:    true,
		fwStampPath:        fwStampPath,
		lastFWStamp:        lastFWStamp,
		fwMode:             FirewallModeBlocklist,
		blocked:            make(map[string]bool),
		allowed:            make(map[string]bool),
		lids:               make(map[string]string),
		chatsByJID:         make(map[string]Chat),
		contactsByJID:      make(map[string]Contact),
		msgCounts:          make(map[string]int),
		chatsWithReactions: make(map[string]bool),
		dirPosByJID:        make(map[string]int),
		dirExactName:       make(map[string][]int),
	}
	if err := d.migrate(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	ChmodSQLiteFiles(dbPath)
	if err := d.MergeMappedLIDs(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	if err := d.BackfillChatNames(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	if err := d.loadCaches(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	if err := d.prepareHotStatements(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

// OpenReadOnly opens an existing SQLite database strictly read-only without running
// schema migrations, LID merges, chat name backfills, or env firewall mutations.
func OpenReadOnly(dbPath string) (*DB, error) {
	if dbPath != ":memory:" {
		if _, err := os.Stat(dbPath); err != nil {
			return nil, fmt.Errorf("stat read-only sqlite: %w", err)
		}
	}
	r, err := sql.Open("sqlite", DSN(dbPath, true))
	if err != nil {
		return nil, fmt.Errorf("open read-only sqlite: %w", err)
	}
	r.SetMaxOpenConns(4)
	r.SetMaxIdleConns(4)
	if err := r.Ping(); err != nil {
		_ = r.Close()
		return nil, err
	}

	fwStampPath := ""
	lastFWStamp := ""
	if dbPath != ":memory:" {
		if abs, aErr := filepath.Abs(dbPath); aErr == nil {
			fwStampPath = abs + ".fw"
		} else {
			fwStampPath = dbPath + ".fw"
		}
		if raw, rErr := os.ReadFile(fwStampPath); rErr == nil {
			lastFWStamp = string(raw)
		}
	}

	d := &DB{
		w:                  r,
		r:                  r,
		readOnly:           true,
		fwStampPath:        fwStampPath,
		lastFWStamp:        lastFWStamp,
		fwMode:             FirewallModeBlocklist,
		blocked:            make(map[string]bool),
		allowed:            make(map[string]bool),
		lids:               make(map[string]string),
		chatsByJID:         make(map[string]Chat),
		contactsByJID:      make(map[string]Contact),
		msgCounts:          make(map[string]int),
		chatsWithReactions: make(map[string]bool),
		dirPosByJID:        make(map[string]int),
		dirExactName:       make(map[string][]int),
	}
	if err := d.loadCaches(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	if err := d.prepareHotStatements(context.Background()); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

func tableColumns(ctx context.Context, q *sql.DB, table string) map[string]bool {
	rows, err := q.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	cols := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk) == nil && name != "" {
			cols[name] = true
		}
	}
	return cols
}

func tableExists(ctx context.Context, q *sql.DB, table string) bool {
	var one int
	return q.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type='table' AND name = ? LIMIT 1`, table).Scan(&one) == nil && one == 1
}

func colOrDefault(cols map[string]bool, col, fallback string) string {
	if cols[col] {
		return col
	}
	return fallback
}

func (d *DB) prepareHotStatements(ctx context.Context) error {
	var err error
	msgCols := `chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id, reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept`
	recentMediaFilter := `AND chat_jid NOT IN (SELECT jid FROM blocked_chats)`
	if d.readOnly {
		cols := tableColumns(ctx, d.r, "messages")
		if len(cols) == 0 {
			return nil
		}
		msgCols = strings.Join([]string{
			"chat_jid", "id", "sender_jid", "sender_name", "from_me", "timestamp", "msg_type", "body",
			"media_caption", "media_mime",
			colOrDefault(cols, "media_filename", "''"),
			colOrDefault(cols, "transcript", "''"),
			colOrDefault(cols, "reply_to_id", "''"),
			colOrDefault(cols, "reply_sender", "''"),
			colOrDefault(cols, "reply_preview", "''"),
			colOrDefault(cols, "edited", "0"),
			colOrDefault(cols, "original_body", "''"),
			colOrDefault(cols, "starred", "0"),
			colOrDefault(cols, "receipt_status", "''"),
			colOrDefault(cols, "pinned_until", "0"),
			colOrDefault(cols, "kept", "0"),
		}, ", ")
		if !tableExists(ctx, d.r, "blocked_chats") {
			recentMediaFilter = ``
		}
	}
	if d.stmtReadThread, err = d.r.PrepareContext(ctx, `SELECT `+msgCols+` FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC, id DESC LIMIT ?`); err != nil {
		return err
	}
	if d.stmtReadThreadAfter, err = d.r.PrepareContext(ctx, `SELECT `+msgCols+` FROM messages WHERE chat_jid = ? AND timestamp >= ? ORDER BY timestamp DESC, id DESC LIMIT ?`); err != nil {
		return err
	}
	if d.stmtCtxBefore, err = d.r.PrepareContext(ctx, `SELECT `+msgCols+` FROM messages WHERE chat_jid = ? AND (timestamp, id) < (?, ?) ORDER BY timestamp DESC, id DESC LIMIT ?`); err != nil {
		return err
	}
	if d.stmtCtxAfter, err = d.r.PrepareContext(ctx, `SELECT `+msgCols+` FROM messages WHERE chat_jid = ? AND (timestamp, id) > (?, ?) ORDER BY timestamp ASC, id ASC LIMIT ?`); err != nil {
		return err
	}
	if d.stmtCountMessages, err = d.r.PrepareContext(ctx, `SELECT COUNT(*) FROM messages`); err != nil {
		return err
	}
	if d.stmtChatSummary, err = d.r.PrepareContext(ctx, `SELECT COUNT(*), COALESCE(MIN(timestamp), 0), COALESCE(MAX(timestamp), 0) FROM messages WHERE chat_jid = ?`); err != nil {
		return err
	}
	if d.stmtRecentMedia, err = d.r.PrepareContext(ctx, `SELECT `+msgCols+` FROM messages WHERE timestamp >= ? AND msg_type IN ('voice_note', 'audio', 'document', 'image', 'video') `+recentMediaFilter+` ORDER BY timestamp DESC LIMIT 12`); err != nil {
		return err
	}
	return nil
}

func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	for _, st := range []*sql.Stmt{
		d.stmtReadThread, d.stmtReadThreadAfter, d.stmtCtxBefore, d.stmtCtxAfter,
		d.stmtCountMessages, d.stmtChatSummary, d.stmtRecentMedia,
	} {
		if st != nil {
			_ = st.Close()
		}
	}
	if d.r != nil && d.r != d.w {
		_ = d.r.Close()
	}
	if d.w != nil {
		if !d.readOnly {
			_, _ = d.w.ExecContext(context.Background(), `PRAGMA optimize;`)
		}
		return d.w.Close()
	}
	return nil
}

func (d *DB) migrate(ctx context.Context) error {
	var userVer int
	_ = d.w.QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&userVer)
	if userVer >= 16 {
		return nil
	}
	if userVer == 0 && tableExists(ctx, d.w, "messages") {
		userVer = 1
	}

	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("migrate begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	v2Upgrade := []string{
		`CREATE INDEX IF NOT EXISTS idx_chats_unreplied_direct ON chats(blocked, archived, is_group, last_message_from_me, last_message_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_media_ts ON messages(timestamp DESC) WHERE msg_type IN ('voice_note', 'audio', 'document', 'image', 'video');`,
		`ALTER TABLE messages ADD COLUMN media_filename TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE messages ADD COLUMN transcript TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE messages ADD COLUMN reply_to_id TEXT NOT NULL DEFAULT '';`,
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
		`DROP TRIGGER IF EXISTS trg_messages_ai;`,
		`DROP TRIGGER IF EXISTS trg_messages_ad;`,
		`DROP TRIGGER IF EXISTS trg_messages_au;`,
		`DROP TABLE IF EXISTS messages_fts;`,
		`CREATE VIRTUAL TABLE messages_fts USING fts5(
			sender_name,
			body,
			media_caption,
			media_filename,
			transcript,
			content='messages',
			content_rowid='rowid',
			tokenize='porter unicode61'
		);`,
		`CREATE TRIGGER trg_messages_ai AFTER INSERT ON messages BEGIN
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.media_filename, new.transcript);
		END;`,
		`CREATE TRIGGER trg_messages_ad AFTER DELETE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.media_filename, old.transcript);
		END;`,
		`CREATE TRIGGER trg_messages_au AFTER UPDATE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.media_filename, old.transcript);
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.media_filename, new.transcript);
		END;`,
		`INSERT INTO messages_fts(messages_fts) VALUES('rebuild');`,
	}

	v4Polls := []string{
		`CREATE TABLE IF NOT EXISTS polls (
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL,
			question TEXT NOT NULL DEFAULT '',
			options_json TEXT NOT NULL DEFAULT '[]',
			max_choices INTEGER NOT NULL DEFAULT 1,
			creator_jid TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (chat_jid, msg_id)
		);`,
		`CREATE TABLE IF NOT EXISTS poll_votes (
			chat_jid TEXT NOT NULL,
			poll_msg_id TEXT NOT NULL,
			voter_jid TEXT NOT NULL,
			voter_name TEXT NOT NULL DEFAULT '',
			selected_json TEXT NOT NULL DEFAULT '[]',
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, poll_msg_id, voter_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_poll_votes_poll ON poll_votes(chat_jid, poll_msg_id);`,
	}

	v5Statuses := []string{
		`CREATE TABLE IF NOT EXISTS statuses (
			id TEXT PRIMARY KEY,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			from_me INTEGER NOT NULL DEFAULT 0,
			timestamp INTEGER NOT NULL,
			msg_type TEXT NOT NULL DEFAULT 'text',
			body TEXT NOT NULL DEFAULT '',
			media_caption TEXT NOT NULL DEFAULT '',
			media_mime TEXT NOT NULL DEFAULT '',
			media_direct_path TEXT NOT NULL DEFAULT '',
			media_key BLOB,
			media_enc_sha256 BLOB,
			media_sha256 BLOB,
			media_file_length INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_ts ON statuses(timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_sender ON statuses(sender_jid, timestamp DESC);`,
	}

	v6Scheduled := []string{
		`CREATE TABLE IF NOT EXISTS scheduled_messages (
			id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL,
			chat_name TEXT NOT NULL DEFAULT '',
			body TEXT NOT NULL DEFAULT '',
			file_path TEXT NOT NULL DEFAULT '',
			caption TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			send_at INTEGER NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			sent_msg_id TEXT NOT NULL DEFAULT '',
			error_text TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sched_due ON scheduled_messages(status, send_at ASC);`,
	}

	v7AutoReply := []string{
		`CREATE TABLE IF NOT EXISTS auto_reply_rules (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			chat_jid TEXT NOT NULL DEFAULT '',
			chat_name TEXT NOT NULL DEFAULT '',
			match_text TEXT NOT NULL DEFAULT '',
			reply_body TEXT NOT NULL,
			dm_only INTEGER NOT NULL DEFAULT 1,
			cooldown_sec INTEGER NOT NULL DEFAULT 300,
			enabled INTEGER NOT NULL DEFAULT 1,
			created_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_autoreply_enabled ON auto_reply_rules(enabled, created_at ASC);`,
	}

	v8RichState := []string{
		`ALTER TABLE chats ADD COLUMN muted_until INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE chats ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE chats ADD COLUMN is_business INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE messages ADD COLUMN starred INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE messages ADD COLUMN receipt_status TEXT NOT NULL DEFAULT '';`,
		`CREATE INDEX IF NOT EXISTS idx_messages_starred ON messages(timestamp DESC) WHERE starred = 1;`,
		`UPDATE chats SET is_business = 1 WHERE is_group = 0 AND EXISTS (SELECT 1 FROM contacts ct WHERE ct.jid = chats.jid AND ct.business_name != '');`,
	}

	v9ReactionsLabels := []string{
		`CREATE TABLE IF NOT EXISTS reactions (
			chat_jid TEXT NOT NULL,
			target_msg_id TEXT NOT NULL,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			emoji TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, target_msg_id, sender_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_reactions_chat_msg ON reactions(chat_jid, target_msg_id);`,
		`CREATE TABLE IF NOT EXISTS labels (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			color INTEGER NOT NULL DEFAULT 0,
			deleted INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS label_associations (
			label_id TEXT NOT NULL,
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (label_id, chat_jid, msg_id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_label_assoc_chat ON label_associations(chat_jid);`,
	}

	v10PerfIndexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_messages_chat_ts_id ON messages(chat_jid, timestamp DESC, id DESC);`,
		`DROP INDEX IF EXISTS idx_messages_chat_ts;`,
		`CREATE INDEX IF NOT EXISTS idx_chats_lid ON chats(lid);`,
	}

	v11ParityAndCalls := []string{
		`ALTER TABLE messages ADD COLUMN pinned_until INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE messages ADD COLUMN kept INTEGER NOT NULL DEFAULT 0;`,
		`CREATE TABLE IF NOT EXISTS event_responses (
			chat_jid TEXT NOT NULL,
			event_msg_id TEXT NOT NULL,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			response TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, event_msg_id, sender_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_event_resp_event ON event_responses(chat_jid, event_msg_id);`,
		`CREATE TABLE IF NOT EXISTS call_recordings (
			call_id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL DEFAULT '',
			chat_name TEXT NOT NULL DEFAULT '',
			direction TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT 'voice',
			started_at INTEGER NOT NULL DEFAULT 0,
			ended_at INTEGER NOT NULL DEFAULT 0,
			duration_sec INTEGER NOT NULL DEFAULT 0,
			audio_path TEXT NOT NULL DEFAULT '',
			video_path TEXT NOT NULL DEFAULT '',
			muxed_path TEXT NOT NULL DEFAULT '',
			transcript TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'recording'
		);`,
		`CREATE INDEX IF NOT EXISTS idx_call_rec_ts ON call_recordings(started_at DESC);`,
	}

	v12FirewallPersistence := []string{
		`CREATE TABLE IF NOT EXISTS blocked_chats (
			jid TEXT PRIMARY KEY,
			blocked_at INTEGER NOT NULL DEFAULT 0
		);`,
		`INSERT OR IGNORE INTO blocked_chats(jid, blocked_at)
		 SELECT jid, updated_at FROM chats WHERE blocked = 1;`,
		`CREATE INDEX IF NOT EXISTS idx_call_rec_chat_ts ON call_recordings(chat_jid, started_at DESC);`,
	}

	v13QuotedReplyContext := []string{
		`ALTER TABLE messages ADD COLUMN reply_sender TEXT NOT NULL DEFAULT '';`,
		`ALTER TABLE messages ADD COLUMN reply_preview TEXT NOT NULL DEFAULT '';`,
	}

	v14Allowlist := []string{
		`CREATE TABLE IF NOT EXISTS firewall_settings (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS allowed_chats (
			jid TEXT PRIMARY KEY,
			allowed_at INTEGER NOT NULL DEFAULT 0
		);`,
	}

	v15EditsAndGroupReceipts := []string{
		`ALTER TABLE messages ADD COLUMN edited INTEGER NOT NULL DEFAULT 0;`,
		`ALTER TABLE messages ADD COLUMN original_body TEXT NOT NULL DEFAULT '';`,
		`CREATE TABLE IF NOT EXISTS message_receipts (
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL,
			reader_jid TEXT NOT NULL,
			reader_name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, msg_id, reader_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_msg_receipts_chat_msg ON message_receipts(chat_jid, msg_id);`,
	}

	v16Ephemeral := []string{
		`ALTER TABLE chats ADD COLUMN ephemeral_expiration INTEGER NOT NULL DEFAULT 0;`,
		`PRAGMA user_version = 16;`,
	}

	if userVer >= 1 && userVer <= 15 {
		var alters []string
		if userVer == 1 {
			alters = append(alters, v2Upgrade...)
		}
		if userVer <= 2 {
			alters = append(alters,
				`ALTER TABLE messages ADD COLUMN media_direct_path TEXT NOT NULL DEFAULT '';`,
				`ALTER TABLE messages ADD COLUMN media_key BLOB;`,
				`ALTER TABLE messages ADD COLUMN media_enc_sha256 BLOB;`,
				`ALTER TABLE messages ADD COLUMN media_sha256 BLOB;`,
				`ALTER TABLE messages ADD COLUMN media_file_length INTEGER NOT NULL DEFAULT 0;`,
			)
		}
		if userVer <= 3 {
			alters = append(alters, v4Polls...)
		}
		if userVer <= 4 {
			alters = append(alters, v5Statuses...)
		}
		if userVer <= 5 {
			alters = append(alters, v6Scheduled...)
		}
		if userVer <= 6 {
			alters = append(alters, v7AutoReply...)
		}
		if userVer <= 7 {
			alters = append(alters, v8RichState...)
		}
		if userVer <= 8 {
			alters = append(alters, v9ReactionsLabels...)
		}
		if userVer <= 9 {
			alters = append(alters, v10PerfIndexes...)
		}
		if userVer <= 10 {
			alters = append(alters, v11ParityAndCalls...)
		}
		if userVer <= 11 {
			alters = append(alters, v12FirewallPersistence...)
		}
		if userVer <= 12 {
			alters = append(alters, v13QuotedReplyContext...)
		}
		if userVer <= 13 {
			alters = append(alters, v14Allowlist...)
		}
		if userVer <= 14 {
			alters = append(alters, v15EditsAndGroupReceipts...)
		}
		alters = append(alters, v16Ephemeral...)
		for _, s := range alters {
			if _, err := tx.ExecContext(ctx, s); err != nil {
				if !strings.Contains(strings.ToLower(err.Error()), "duplicate column") {
					return fmt.Errorf("migrate v16: %w\nSQL: %s", err, s)
				}
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("migrate v16 commit: %w", err)
		}
		_, _ = d.w.ExecContext(ctx, `PRAGMA optimize;`)
		return nil
	}

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			phone TEXT NOT NULL DEFAULT '',
			lid TEXT NOT NULL DEFAULT '',
			is_group INTEGER NOT NULL DEFAULT 0,
			is_business INTEGER NOT NULL DEFAULT 0,
			unread_count INTEGER NOT NULL DEFAULT 0,
			archived INTEGER NOT NULL DEFAULT 0,
			pinned INTEGER NOT NULL DEFAULT 0,
			muted_until INTEGER NOT NULL DEFAULT 0,
			blocked INTEGER NOT NULL DEFAULT 0,
			last_message_at INTEGER NOT NULL DEFAULT 0,
			last_message_preview TEXT NOT NULL DEFAULT '',
			last_message_from_me INTEGER NOT NULL DEFAULT 0,
			ephemeral_expiration INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_last_msg ON chats(last_message_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_unreplied ON chats(blocked, archived, last_message_from_me, last_message_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_unreplied_direct ON chats(blocked, archived, is_group, last_message_from_me, last_message_at DESC);`,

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
			media_direct_path TEXT NOT NULL DEFAULT '',
			media_key BLOB,
			media_enc_sha256 BLOB,
			media_sha256 BLOB,
			media_file_length INTEGER NOT NULL DEFAULT 0,
			transcript TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			reply_sender TEXT NOT NULL DEFAULT '',
			reply_preview TEXT NOT NULL DEFAULT '',
			edited INTEGER NOT NULL DEFAULT 0,
			original_body TEXT NOT NULL DEFAULT '',
			starred INTEGER NOT NULL DEFAULT 0,
			receipt_status TEXT NOT NULL DEFAULT '',
			pinned_until INTEGER NOT NULL DEFAULT 0,
			kept INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_chat_ts_id ON messages(chat_jid, timestamp DESC, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_media_ts ON messages(timestamp DESC) WHERE msg_type IN ('voice_note', 'audio', 'document', 'image', 'video');`,
		`CREATE INDEX IF NOT EXISTS idx_messages_type_ts ON messages(msg_type, timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_starred ON messages(timestamp DESC) WHERE starred = 1;`,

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
		`CREATE TABLE IF NOT EXISTS polls (
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL,
			question TEXT NOT NULL DEFAULT '',
			options_json TEXT NOT NULL DEFAULT '[]',
			max_choices INTEGER NOT NULL DEFAULT 1,
			creator_jid TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (chat_jid, msg_id)
		);`,
		`CREATE TABLE IF NOT EXISTS poll_votes (
			chat_jid TEXT NOT NULL,
			poll_msg_id TEXT NOT NULL,
			voter_jid TEXT NOT NULL,
			voter_name TEXT NOT NULL DEFAULT '',
			selected_json TEXT NOT NULL DEFAULT '[]',
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, poll_msg_id, voter_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_poll_votes_poll ON poll_votes(chat_jid, poll_msg_id);`,

		`DROP TRIGGER IF EXISTS trg_messages_ai;`,
		`DROP TRIGGER IF EXISTS trg_messages_ad;`,
		`DROP TRIGGER IF EXISTS trg_messages_au;`,
		`DROP TABLE IF EXISTS messages_fts;`,
		`CREATE VIRTUAL TABLE messages_fts USING fts5(
			sender_name,
			body,
			media_caption,
			media_filename,
			transcript,
			content='messages',
			content_rowid='rowid',
			tokenize='porter unicode61'
		);`,
		`CREATE TRIGGER trg_messages_ai AFTER INSERT ON messages BEGIN
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.media_filename, new.transcript);
		END;`,
		`CREATE TRIGGER trg_messages_ad AFTER DELETE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.media_filename, old.transcript);
		END;`,
		`CREATE TRIGGER trg_messages_au AFTER UPDATE ON messages BEGIN
			INSERT INTO messages_fts(messages_fts, rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES ('delete', old.rowid, old.sender_name, old.body, old.media_caption, old.media_filename, old.transcript);
			INSERT INTO messages_fts(rowid, sender_name, body, media_caption, media_filename, transcript)
			VALUES (new.rowid, new.sender_name, new.body, new.media_caption, new.media_filename, new.transcript);
		END;`,
		`INSERT INTO messages_fts(messages_fts) VALUES('rebuild');`,
		`CREATE TABLE IF NOT EXISTS statuses (
			id TEXT PRIMARY KEY,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			from_me INTEGER NOT NULL DEFAULT 0,
			timestamp INTEGER NOT NULL,
			msg_type TEXT NOT NULL DEFAULT 'text',
			body TEXT NOT NULL DEFAULT '',
			media_caption TEXT NOT NULL DEFAULT '',
			media_mime TEXT NOT NULL DEFAULT '',
			media_direct_path TEXT NOT NULL DEFAULT '',
			media_key BLOB,
			media_enc_sha256 BLOB,
			media_sha256 BLOB,
			media_file_length INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_ts ON statuses(timestamp DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_sender ON statuses(sender_jid, timestamp DESC);`,
		`CREATE TABLE IF NOT EXISTS scheduled_messages (
			id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL,
			chat_name TEXT NOT NULL DEFAULT '',
			body TEXT NOT NULL DEFAULT '',
			file_path TEXT NOT NULL DEFAULT '',
			caption TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT '',
			reply_to_id TEXT NOT NULL DEFAULT '',
			send_at INTEGER NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			sent_msg_id TEXT NOT NULL DEFAULT '',
			error_text TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sched_due ON scheduled_messages(status, send_at ASC);`,
		`CREATE TABLE IF NOT EXISTS auto_reply_rules (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			chat_jid TEXT NOT NULL DEFAULT '',
			chat_name TEXT NOT NULL DEFAULT '',
			match_text TEXT NOT NULL DEFAULT '',
			reply_body TEXT NOT NULL,
			dm_only INTEGER NOT NULL DEFAULT 1,
			cooldown_sec INTEGER NOT NULL DEFAULT 300,
			enabled INTEGER NOT NULL DEFAULT 1,
			created_at INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_autoreply_enabled ON auto_reply_rules(enabled, created_at ASC);`,
		`CREATE TABLE IF NOT EXISTS reactions (
			chat_jid TEXT NOT NULL,
			target_msg_id TEXT NOT NULL,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			emoji TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, target_msg_id, sender_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_reactions_chat_msg ON reactions(chat_jid, target_msg_id);`,
		`CREATE TABLE IF NOT EXISTS labels (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			color INTEGER NOT NULL DEFAULT 0,
			deleted INTEGER NOT NULL DEFAULT 0,
			updated_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS label_associations (
			label_id TEXT NOT NULL,
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (label_id, chat_jid, msg_id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_label_assoc_chat ON label_associations(chat_jid);`,
		`CREATE INDEX IF NOT EXISTS idx_chats_lid ON chats(lid);`,
		`CREATE TABLE IF NOT EXISTS event_responses (
			chat_jid TEXT NOT NULL,
			event_msg_id TEXT NOT NULL,
			sender_jid TEXT NOT NULL,
			sender_name TEXT NOT NULL DEFAULT '',
			response TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, event_msg_id, sender_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_event_resp_event ON event_responses(chat_jid, event_msg_id);`,
		`CREATE TABLE IF NOT EXISTS call_recordings (
			call_id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL DEFAULT '',
			chat_name TEXT NOT NULL DEFAULT '',
			direction TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT 'voice',
			started_at INTEGER NOT NULL DEFAULT 0,
			ended_at INTEGER NOT NULL DEFAULT 0,
			duration_sec INTEGER NOT NULL DEFAULT 0,
			audio_path TEXT NOT NULL DEFAULT '',
			video_path TEXT NOT NULL DEFAULT '',
			muxed_path TEXT NOT NULL DEFAULT '',
			transcript TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'recording'
		);`,
		`CREATE INDEX IF NOT EXISTS idx_call_rec_ts ON call_recordings(started_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_call_rec_chat_ts ON call_recordings(chat_jid, started_at DESC);`,
		`CREATE TABLE IF NOT EXISTS blocked_chats (
			jid TEXT PRIMARY KEY,
			blocked_at INTEGER NOT NULL DEFAULT 0
		);`,
		`INSERT OR IGNORE INTO blocked_chats(jid, blocked_at)
		 SELECT jid, updated_at FROM chats WHERE blocked = 1;`,
		`CREATE TABLE IF NOT EXISTS firewall_settings (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS allowed_chats (
			jid TEXT PRIMARY KEY,
			allowed_at INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE TABLE IF NOT EXISTS message_receipts (
			chat_jid TEXT NOT NULL,
			msg_id TEXT NOT NULL,
			reader_jid TEXT NOT NULL,
			reader_name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (chat_jid, msg_id, reader_jid)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_msg_receipts_chat_msg ON message_receipts(chat_jid, msg_id);`,
		`PRAGMA user_version = 16;`,
	}
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("migrate: %w\nSQL: %s", err, s)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("migrate commit: %w", err)
	}
	_, _ = d.w.ExecContext(ctx, `PRAGMA optimize;`)
	return nil
}

func (d *DB) loadCaches(ctx context.Context) error {
	chatQuery := `
		SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration
		FROM chats
	`
	loadChats := true
	if d.readOnly {
		chatCols := tableColumns(ctx, d.r, "chats")
		if len(chatCols) == 0 {
			loadChats = false
		} else {
			d.hasEphemeralCol = chatCols["ephemeral_expiration"]
			chatQuery = fmt.Sprintf(`
				SELECT jid, name, phone, lid, is_group, %s, unread_count, archived, %s, %s, blocked, last_message_at, last_message_preview, last_message_from_me, %s
				FROM chats
			`,
				colOrDefault(chatCols, "is_business", "0"),
				colOrDefault(chatCols, "pinned", "0"),
				colOrDefault(chatCols, "muted_until", "0"),
				colOrDefault(chatCols, "ephemeral_expiration", "0"),
			)
		}
	}
	if loadChats {
		cRows, err := d.r.QueryContext(ctx, chatQuery)
		if err != nil {
			return err
		}
		for cRows.Next() {
			var c Chat
			var isGroup, isBiz, archived, pinned, blocked, fromMe int
			var eph int64
			if err := cRows.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &isBiz, &c.UnreadCount, &archived, &pinned, &c.MutedUntil, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe, &eph); err == nil && c.JID != "" {
				c.IsGroup, c.IsBusiness, c.Archived, c.Pinned, c.Blocked, c.LastMessageFromMe = isGroup != 0, isBiz != 0, archived != 0, pinned != 0, blocked != 0, fromMe != 0
				if eph > 0 {
					c.EphemeralExpiration = uint32(eph)
				}
				d.chatsByJID[c.JID] = c
				if c.Blocked {
					d.blocked[c.JID] = true
				}
			}
		}
		if err := cRows.Err(); err != nil {
			_ = cRows.Close()
			return err
		}
		_ = cRows.Close()
	}

	if bRows, bErr := d.r.QueryContext(ctx, `SELECT jid FROM blocked_chats`); bErr == nil {
		for bRows.Next() {
			var jid string
			if bRows.Scan(&jid) == nil && jid != "" {
				canon := canonicalJIDKey(jid)
				d.blocked[canon] = true
				if ch, ok := d.chatsByJID[canon]; ok && !ch.Blocked {
					ch.Blocked = true
					d.chatsByJID[canon] = ch
				}
			}
		}
		_ = bRows.Close()
	}

	var modeVal string
	if d.r.QueryRowContext(ctx, `SELECT value FROM firewall_settings WHERE key = 'mode' LIMIT 1`).Scan(&modeVal) == nil {
		if norm, err := NormalizeFirewallMode(modeVal); err == nil {
			d.fwMode = norm
		}
	}
	if aRows, aErr := d.r.QueryContext(ctx, `SELECT jid FROM allowed_chats`); aErr == nil {
		for aRows.Next() {
			var jid string
			if aRows.Scan(&jid) == nil && jid != "" {
				d.allowed[canonicalJIDKey(jid)] = true
			}
		}
		_ = aRows.Close()
	}

	ctRows, err := d.r.QueryContext(ctx, `SELECT jid, phone, lid, full_name, push_name, business_name FROM contacts`)
	if err != nil {
		if !d.readOnly {
			return err
		}
	} else {
		for ctRows.Next() {
			var ct Contact
			if err := ctRows.Scan(&ct.JID, &ct.Phone, &ct.LID, &ct.FullName, &ct.PushName, &ct.BusinessName); err == nil && ct.JID != "" {
				d.contactsByJID[ct.JID] = ct
			}
		}
		if err := ctRows.Err(); err != nil {
			_ = ctRows.Close()
			return err
		}
		_ = ctRows.Close()
	}

	lRows, err := d.r.QueryContext(ctx, `SELECT lid, phone_jid FROM lid_map`)
	if err != nil {
		if !d.readOnly {
			return err
		}
	} else {
		for lRows.Next() {
			var lid, pn string
			if err := lRows.Scan(&lid, &pn); err == nil && lid != "" && pn != "" {
				d.lids[lid] = pn
			}
		}
		if err := lRows.Err(); err != nil {
			_ = lRows.Close()
			return err
		}
		if err := lRows.Close(); err != nil {
			return err
		}
	}

	var total int64
	if mcRows, err := d.r.QueryContext(ctx, `SELECT chat_jid, COUNT(*) FROM messages GROUP BY chat_jid`); err == nil {
		for mcRows.Next() {
			var jid string
			var cnt int
			if mcRows.Scan(&jid, &cnt) == nil && jid != "" {
				d.msgCounts[jid] = cnt
				total += int64(cnt)
			}
		}
		_ = mcRows.Close()
	}
	d.totalMsgs.Store(total)

	if rxRows, err := d.r.QueryContext(ctx, `SELECT DISTINCT chat_jid FROM reactions WHERE emoji != ''`); err == nil {
		for rxRows.Next() {
			var jid string
			if rxRows.Scan(&jid) == nil && jid != "" {
				d.chatsWithReactions[jid] = true
			}
		}
		_ = rxRows.Close()
	}

	d.mu.Lock()
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
	return nil
}

// rebuildDirIndexLocked pre-computes normalized lowercase names, tokens, digits, and an O(1) exact-name
// lookup table sorted by LastMessageAt DESC so ResolveChat runs in <10us with near-zero allocations.
func (d *DB) rebuildDirIndexLocked() {
	entries := make([]dirEntry, 0, len(d.chatsByJID)+len(d.contactsByJID))
	addEntry := func(ch Chat, hasChat bool, rawNames ...string) {
		var namesLower []string
		seenName := make(map[string]bool, 4)
		var tokens []string
		seenTok := make(map[string]bool, 6)
		for _, rn := range rawNames {
			nl := foldAccents(strings.TrimSpace(rn))
			if nl == "" || seenName[nl] {
				continue
			}
			seenName[nl] = true
			namesLower = append(namesLower, nl)
			for _, tok := range splitWordTokens(nl) {
				if !seenTok[tok] {
					seenTok[tok] = true
					tokens = append(tokens, tok)
				}
			}
		}
		entries = append(entries, dirEntry{
			chat:       ch,
			hasChat:    hasChat,
			jidLower:   strings.ToLower(ch.JID),
			namesLower: namesLower,
			tokens:     tokens,
			digits:     firstNonEmptyStr(ch.Phone, stripNonDigits(ch.JID)),
		})
	}

	for jid, ch := range d.chatsByJID {
		if ch.Blocked || d.blocked[jid] || (d.fwMode == FirewallModeAllowlist && !d.allowed[jid]) {
			continue
		}
		if ct, ok := d.contactsByJID[jid]; ok {
			if ch.Name == "" {
				ch.Name = ct.DisplayName()
			}
			if ct.BusinessName != "" {
				ch.IsBusiness = true
			}
			addEntry(ch, true, ch.Name, ct.FullName, ct.PushName, ct.BusinessName)
		} else {
			addEntry(ch, true, ch.Name)
		}
	}
	for jid, ct := range d.contactsByJID {
		if _, exists := d.chatsByJID[jid]; exists || d.blocked[jid] || (d.fwMode == FirewallModeAllowlist && !d.allowed[jid]) {
			continue
		}
		ch := Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID}
		addEntry(ch, false, ch.Name, ct.FullName, ct.PushName, ct.BusinessName)
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].chat.LastMessageAt != entries[j].chat.LastMessageAt {
			return entries[i].chat.LastMessageAt > entries[j].chat.LastMessageAt
		}
		return entries[i].chat.JID < entries[j].chat.JID
	})

	exact := make(map[string][]int, len(entries)*2)
	posByJID := make(map[string]int, len(entries))
	for i := range entries {
		posByJID[entries[i].chat.JID] = i
		for _, nl := range entries[i].namesLower {
			exact[nl] = append(exact[nl], i)
		}
	}
	d.dirIndex = entries
	d.dirPosByJID = posByJID
	d.dirExactName = exact
}

// updateDirEntryInPlaceLocked updates non-sort-key chat fields (Archived, UnreadCount,
// MutedUntil, Pinned, EphemeralExpiration) in O(1) without rebuilding or re-sorting dirIndex.
func (d *DB) updateDirEntryInPlaceLocked(jid string, ch Chat) {
	if idx, ok := d.dirPosByJID[jid]; ok && idx >= 0 && idx < len(d.dirIndex) && d.dirIndex[idx].chat.JID == jid {
		d.dirIndex[idx].chat.Archived = ch.Archived
		d.dirIndex[idx].chat.UnreadCount = ch.UnreadCount
		d.dirIndex[idx].chat.MutedUntil = ch.MutedUntil
		d.dirIndex[idx].chat.Pinned = ch.Pinned
		d.dirIndex[idx].chat.EphemeralExpiration = ch.EphemeralExpiration
	}
}

// canonicalJIDKey normalizes JID casing and strips :device AD suffixes (e.g.
// "911111111111:0@S.WHATSAPP.NET" -> "911111111111@s.whatsapp.net") with zero
// allocations on the common already-canonical fast path.
func canonicalJIDKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			s = strings.ToLower(s)
			break
		}
	}
	if at := strings.IndexByte(s, '@'); at > 0 {
		if colon := strings.IndexByte(s[:at], ':'); colon >= 0 {
			return s[:colon] + s[at:]
		}
	}
	return s
}

// resolveLIDLocked resolves @lid JIDs while caller holds d.mu (RLock or Lock).
func (d *DB) resolveLIDLocked(jid string) string {
	trimmed := strings.TrimSpace(jid)
	if trimmed == "" {
		return ""
	}
	canon := canonicalJIDKey(trimmed)
	if !strings.HasSuffix(canon, "@lid") {
		if strings.ContainsRune(trimmed, '@') {
			return canon
		}
		return trimmed
	}
	if pn := d.lids[canon]; pn != "" {
		return pn
	}
	if pn := d.lids[trimmed]; pn != "" {
		return pn
	}
	return canon
}

// ResolveLID resolves @lid JIDs in O(1) from the in-memory cache.
func (d *DB) ResolveLID(jid string) string {
	trimmed := strings.TrimSpace(jid)
	if trimmed == "" {
		return ""
	}
	canon := canonicalJIDKey(trimmed)
	if !strings.HasSuffix(canon, "@lid") {
		if strings.ContainsRune(trimmed, '@') {
			return canon
		}
		return trimmed
	}
	d.mu.RLock()
	pn := d.lids[canon]
	if pn == "" {
		pn = d.lids[trimmed]
	}
	d.mu.RUnlock()
	if pn != "" {
		return pn
	}
	return canon
}

// ResolvePNToLID returns a known @lid JID mapped to the given phone JID, or "".
func (d *DB) ResolvePNToLID(pnJID string) string {
	canon := canonicalJIDKey(strings.TrimSpace(pnJID))
	if canon == "" || strings.HasSuffix(canon, "@lid") {
		return ""
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	for lid, pn := range d.lids {
		if pn == canon && strings.HasSuffix(lid, "@lid") {
			return lid
		}
	}
	return ""
}

// IsBlocked returns true in O(1) if the chat (or its resolved @lid, AD-stripped JID, or raw phone)
// is explicitly blocked OR disallowed under strict allowlist mode.
func (d *DB) IsBlocked(chatJID string) bool {
	d.maybeSyncFirewall()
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
	blk := d.blocked[resolved] || d.blocked[canon] || d.blocked[trimmed] || (phoneJID != "" && d.blocked[phoneJID])
	if !blk && d.fwMode == FirewallModeAllowlist {
		allowed := d.allowed[resolved] || d.allowed[canon] || d.allowed[trimmed] || (phoneJID != "" && d.allowed[phoneJID])
		blk = !allowed
	}
	d.mu.RUnlock()
	return blk
}

// ResolveChat resolves a JID, @lid, phone number, or fuzzy/token-set/typo display name in memory
// (<10us, zero SQLite queries). Returns (exact, nil) when unambiguous, (nil, topCandidates) when ambiguous,
// or (nil, nil) if not found. Candidates are pre-sorted by recency (LastMessageAt DESC).
func (d *DB) ResolveChat(input string) (*Chat, []Chat) {
	q := strings.TrimSpace(input)
	if q == "" {
		return nil, nil
	}
	resolved := d.ResolveLID(q)
	qLower := foldAccents(q)

	d.mu.RLock()
	defer d.mu.RUnlock()

	// 1. Exact canonical JID match (O(1)).
	if ch, ok := d.chatsByJID[resolved]; ok {
		cp := ch
		return &cp, nil
	}
	if ct, ok := d.contactsByJID[resolved]; ok {
		return &Chat{JID: ct.JID, Name: ct.DisplayName(), Phone: ct.Phone, LID: ct.LID, Blocked: d.blocked[ct.JID]}, nil
	}

	// 2. Exact case-insensitive full name match (O(1)).
	if idxs, ok := d.dirExactName[qLower]; ok && len(idxs) > 0 {
		if len(idxs) == 1 {
			cp := d.dirIndex[idxs[0]].chat
			return &cp, nil
		}
		out := make([]Chat, 0, minInt(len(idxs), 5))
		for _, idx := range idxs {
			out = append(out, d.dirIndex[idx].chat)
			if len(out) == 5 {
				break
			}
		}
		return nil, out
	}

	// 3. Exact phone digits match (or unique 10+ digit suffix match).
	digits := stripNonDigits(q)
	if len(digits) >= 7 && (len(digits) == len(q) || looksLikePhone(q)) {
		var phoneMatches []Chat
		for i := range d.dirIndex {
			e := &d.dirIndex[i]
			if e.digits != "" && (e.digits == digits || (len(digits) >= 10 && strings.HasSuffix(e.digits, digits)) || (len(e.digits) >= 10 && strings.HasSuffix(digits, e.digits))) {
				phoneMatches = append(phoneMatches, e.chat)
				if len(phoneMatches) == 5 {
					break
				}
			}
		}
		if len(phoneMatches) == 1 {
			return &phoneMatches[0], nil
		}
		if len(phoneMatches) > 1 {
			return nil, phoneMatches
		}
		if !strings.Contains(q, "@") && len(digits) >= 10 {
			newJID := digits + "@s.whatsapp.net"
			return &Chat{JID: newJID, Name: "+" + digits, Phone: digits, Blocked: d.blocked[newJID]}, nil
		}
	}

	// 4. Prefix, token-set (reordered/punctuation-insensitive), or substring/digit match.
	qTokens := splitWordTokens(qLower)
	var prefixMatches, tokenMatches, subMatches []Chat
	for i := range d.dirIndex {
		e := &d.dirIndex[i]
		matchedPrefix, matchedTokens, matchedSub := false, false, false
		for _, nl := range e.namesLower {
			if strings.HasPrefix(nl, qLower) {
				matchedPrefix = true
				break
			}
			if strings.Contains(nl, qLower) {
				matchedSub = true
			}
		}
		if !matchedPrefix && len(qTokens) > 0 && matchAllTokensPrefix(qTokens, e.tokens) {
			matchedTokens = true
		}
		if !matchedPrefix && !matchedTokens && !matchedSub && len(digits) >= 4 && strings.Contains(e.digits, digits) {
			matchedSub = true
		}
		switch {
		case matchedPrefix:
			if len(prefixMatches) < 5 {
				prefixMatches = append(prefixMatches, e.chat)
			}
		case matchedTokens:
			if len(tokenMatches) < 5 {
				tokenMatches = append(tokenMatches, e.chat)
			}
		case matchedSub:
			if len(subMatches) < 5 {
				subMatches = append(subMatches, e.chat)
			}
		}
	}

	if len(prefixMatches) == 1 && len(tokenMatches) == 0 && len(subMatches) == 0 {
		return &prefixMatches[0], nil
	}
	if len(prefixMatches) == 0 && len(tokenMatches) == 1 && len(subMatches) == 0 {
		return &tokenMatches[0], nil
	}
	combined := make([]Chat, 0, minInt(len(prefixMatches)+len(tokenMatches)+len(subMatches), 5))
	for _, group := range [][]Chat{prefixMatches, tokenMatches, subMatches} {
		for _, c := range group {
			combined = append(combined, c)
			if len(combined) == 5 {
				break
			}
		}
		if len(combined) == 5 {
			break
		}
	}
	if len(combined) == 1 {
		return &combined[0], nil
	}
	if len(combined) > 1 {
		return nil, combined
	}

	// 5. Typo-tolerant Levenshtein fallback (1 edit for len>=4, 2 edits for len>=7).
	if len(qLower) >= 4 {
		maxDist := 1
		if len(qLower) >= 7 {
			maxDist = 2
		}
		var typoMatches []Chat
		for i := range d.dirIndex {
			e := &d.dirIndex[i]
			matched := false
			for _, nl := range e.namesLower {
				if levenshteinWithin(qLower, nl, maxDist) {
					matched = true
					break
				}
			}
			if !matched && len(qTokens) == 1 {
				for _, tok := range e.tokens {
					if levenshteinWithin(qTokens[0], tok, 1) {
						matched = true
						break
					}
				}
			}
			if !matched && len(qTokens) > 1 && matchAllTokensFuzzy(qTokens, e.tokens) {
				matched = true
			}
			if matched {
				typoMatches = append(typoMatches, e.chat)
				if len(typoMatches) == 5 {
					break
				}
			}
		}
		if len(typoMatches) == 1 {
			return &typoMatches[0], nil
		}
		if len(typoMatches) > 1 {
			return nil, typoMatches
		}
	}
	return nil, nil
}

// ResolveChatForRead resolves a chat for read-only tools: if multiple candidates match,
// returns the highest-priority / most recent match immediately plus the remaining alternatives
// so read-only calls succeed in 1 turn instead of forcing a retry.
func (d *DB) ResolveChatForRead(input string) (*Chat, []Chat) {
	exact, cands := d.ResolveChat(input)
	if exact != nil {
		return exact, nil
	}
	if len(cands) > 0 {
		best := cands[0]
		return &best, cands[1:]
	}
	return nil, nil
}

func looksLikePhone(s string) bool {
	for _, r := range s {
		if (r >= '0' && r <= '9') || r == '+' || r == '-' || r == ' ' || r == '(' || r == ')' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func splitWordTokens(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func matchAllTokensPrefix(qTokens, entryTokens []string) bool {
	if len(qTokens) == 0 || len(entryTokens) == 0 {
		return false
	}
	for _, qt := range qTokens {
		found := false
		for _, et := range entryTokens {
			if strings.HasPrefix(et, qt) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func matchAllTokensFuzzy(qTokens, entryTokens []string) bool {
	if len(qTokens) == 0 || len(entryTokens) == 0 {
		return false
	}
	for _, qt := range qTokens {
		found := false
		d := 0
		if len(qt) >= 4 {
			d = 1
		}
		for _, et := range entryTokens {
			if strings.HasPrefix(et, qt) || (d > 0 && levenshteinWithin(qt, et, d)) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func levenshteinWithin(a, b string, maxDist int) bool {
	la, lb := len(a), len(b)
	if la-lb > maxDist || lb-la > maxDist {
		return false
	}
	if a == b {
		return true
	}
	if la == 0 {
		return lb <= maxDist
	}
	if lb == 0 {
		return la <= maxDist
	}
	// Stack-allocated small row buffer for typical contact names.
	var prevBuf, currBuf [64]int
	var prev, curr []int
	if lb+1 <= len(prevBuf) {
		prev, curr = prevBuf[:lb+1], currBuf[:lb+1]
	} else {
		prev, curr = make([]int, lb+1), make([]int, lb+1)
	}
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		rowMin := curr[0]
		ai := a[i-1]
		for j := 1; j <= lb; j++ {
			cost := 1
			if ai == b[j-1] {
				cost = 0
			}
			v := prev[j] + 1
			if ins := curr[j-1] + 1; ins < v {
				v = ins
			}
			if sub := prev[j-1] + cost; sub < v {
				v = sub
			}
			curr[j] = v
			if v < rowMin {
				rowMin = v
			}
		}
		if rowMin > maxDist {
			return false
		}
		prev, curr = curr, prev
	}
	return prev[lb] <= maxDist
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (d *DB) SetChatBlocked(ctx context.Context, jid string, blocked bool) error {
	resolved := canonicalJIDKey(d.ResolveLID(strings.TrimSpace(jid)))
	if resolved == "" {
		return nil
	}
	if !strings.ContainsRune(resolved, '@') {
		if digs := stripNonDigits(resolved); len(digs) >= 7 {
			resolved = digs + "@s.whatsapp.net"
		}
	}
	phone := phoneFromJID(resolved)
	now := time.Now().Unix()
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if blocked {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO blocked_chats(jid, blocked_at) VALUES(?, ?)
			ON CONFLICT(jid) DO UPDATE SET blocked_at = excluded.blocked_at
		`, resolved, now); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM blocked_chats
			WHERE jid = ? OR jid IN (SELECT lid FROM lid_map WHERE phone_jid = ?)
		`, resolved, resolved); err != nil {
			return err
		}
		_, _ = tx.ExecContext(ctx, `
			UPDATE chats SET blocked = 0, updated_at = ?
			WHERE jid IN (SELECT lid FROM lid_map WHERE phone_jid = ?)
		`, now, resolved)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chats(jid, phone, blocked, updated_at) VALUES(?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			phone = CASE WHEN chats.phone = '' AND excluded.phone != '' THEN excluded.phone ELSE chats.phone END,
			blocked = excluded.blocked,
			updated_at = excluded.updated_at
	`, resolved, phone, boolInt(blocked), now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	d.mu.Lock()
	if blocked {
		d.blocked[resolved] = true
	} else {
		delete(d.blocked, resolved)
		for lid, pn := range d.lids {
			if pn == resolved {
				delete(d.blocked, lid)
				delete(d.blocked, canonicalJIDKey(lid))
				if lch, ok := d.chatsByJID[lid]; ok {
					lch.Blocked = false
					d.chatsByJID[lid] = lch
				}
			}
		}
	}
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.Blocked = blocked
		if ch.Phone == "" && phone != "" {
			ch.Phone = phone
		}
		d.chatsByJID[resolved] = ch
	} else {
		d.chatsByJID[resolved] = Chat{JID: resolved, Phone: phone, Blocked: blocked}
	}
	d.rebuildDirIndexLocked()
	stampPath, stampVal := d.nextFWStampLocked()
	d.mu.Unlock()
	d.writeFWStampFile(stampPath, stampVal)
	return nil
}

var fwStampSeq atomic.Uint64

// SyncExternalFirewall refreshes the in-memory firewall cache whenever an external CLI
// process (such as `waconnect firewall unblock`) modifies blocked chats in SQLite.
func (d *DB) SyncExternalFirewall(_ context.Context) {
	if d.fwStampPath == "" {
		return
	}
	fi, err := os.Stat(d.fwStampPath)
	if err != nil {
		return
	}
	modNano := fi.ModTime().UnixNano()
	sz := fi.Size()
	d.mu.RLock()
	unchanged := d.lastFWStamp != "" &&
		d.lastFWInfo != nil && os.SameFile(d.lastFWInfo, fi) &&
		modNano == d.lastFWModNano && sz == d.lastFWSize &&
		time.Since(fi.ModTime()) > 50*time.Millisecond
	d.mu.RUnlock()
	if unchanged {
		return
	}
	raw, err := os.ReadFile(d.fwStampPath)
	if err != nil {
		return
	}
	stamp := string(raw)
	d.mu.RLock()
	same := stamp == d.lastFWStamp
	d.mu.RUnlock()
	if same {
		d.mu.Lock()
		d.lastFWModNano = modNano
		d.lastFWSize = sz
		d.lastFWInfo = fi
		d.mu.Unlock()
		return
	}
	// Decouple SQLite reload from request cancellation so a disconnected client can never
	// truncate the scan and wipe the in-memory privacy firewall.
	qCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rows, err := d.r.QueryContext(qCtx, `SELECT jid FROM blocked_chats UNION SELECT jid FROM chats WHERE blocked = 1`)
	if err != nil {
		return
	}
	newBlocked := make(map[string]bool)
	for rows.Next() {
		var jid string
		if err := rows.Scan(&jid); err != nil {
			_ = rows.Close()
			return
		}
		if jid != "" {
			newBlocked[canonicalJIDKey(jid)] = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return
	}
	_ = rows.Close()

	newMode := FirewallModeBlocklist
	var modeVal string
	if d.r.QueryRowContext(qCtx, `SELECT value FROM firewall_settings WHERE key = 'mode' LIMIT 1`).Scan(&modeVal) == nil {
		if norm, err := NormalizeFirewallMode(modeVal); err == nil {
			newMode = norm
		}
	}
	newAllowed := make(map[string]bool)
	if aRows, aErr := d.r.QueryContext(qCtx, `SELECT jid FROM allowed_chats`); aErr == nil {
		for aRows.Next() {
			var jid string
			if aRows.Scan(&jid) == nil && jid != "" {
				newAllowed[canonicalJIDKey(jid)] = true
			}
		}
		_ = aRows.Close()
	}

	d.mu.Lock()
	d.fwMode = newMode
	d.blocked = newBlocked
	d.allowed = newAllowed
	for jid, ch := range d.chatsByJID {
		ch.Blocked = newBlocked[canonicalJIDKey(jid)]
		d.chatsByJID[jid] = ch
	}
	d.lastFWStamp = stamp
	d.lastFWModNano = modNano
	d.lastFWSize = sz
	d.lastFWInfo = fi
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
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

func (d *DB) UpsertPoll(ctx context.Context, p Poll) error {
	return d.UpsertBatch(ctx, Batch{Polls: []Poll{p}})
}

func (d *DB) UpsertPollVote(ctx context.Context, v PollVote) error {
	return d.UpsertBatch(ctx, Batch{PollVotes: []PollVote{v}})
}

// UpsertBatch applies LIDs, chats, messages, polls, poll votes, and contacts in ONE single SQLite transaction
// (running contacts last so chat names backfill immediately) and keeps in-memory caches synchronized.
func (d *DB) UpsertBatch(ctx context.Context, b Batch) error {
	if len(b.LIDs) == 0 && len(b.Contacts) == 0 && len(b.Chats) == 0 && len(b.Messages) == 0 && len(b.Polls) == 0 && len(b.PollVotes) == 0 && len(b.Reactions) == 0 {
		return nil
	}
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().Unix()

	var mergedLIDs []lidMergePair
	var batchLIDMap map[string]string
	if len(b.LIDs) > 0 {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO lid_map(lid, phone_jid, updated_at) VALUES(?, ?, ?)
			ON CONFLICT(lid) DO UPDATE SET phone_jid = excluded.phone_jid, updated_at = excluded.updated_at
		`)
		if err != nil {
			return err
		}
		var candidateMerges []lidMergePair
		seenMerge := make(map[string]bool)
		batchLIDMap = make(map[string]string, len(b.LIDs))
		d.mu.RLock()
		for _, pair := range b.LIDs {
			lid, pn := strings.TrimSpace(pair[0]), strings.TrimSpace(pair[1])
			if lid != "" && pn != "" {
				batchLIDMap[lid] = pn
				if isMergeableLIDPair(lid, pn) && !seenMerge[lid] {
					_, hasChat := d.chatsByJID[lid]
					_, hasContact := d.contactsByJID[lid]
					_, hasMsgs := d.msgCounts[lid]
					if hasChat || hasContact || hasMsgs || d.lids[lid] != pn || d.blocked[canonicalJIDKey(lid)] || d.allowed[canonicalJIDKey(lid)] {
						seenMerge[lid] = true
						candidateMerges = append(candidateMerges, lidMergePair{lid: lid, pn: pn})
					}
				}
			}
		}
		d.mu.RUnlock()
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
		for _, p := range candidateMerges {
			merged, mErr := mergeLIDIntoPNTx(ctx, tx, p.lid, p.pn, now)
			if mErr != nil {
				return mErr
			}
			if merged {
				mergedLIDs = append(mergedLIDs, p)
			}
		}
	}
	resolveBatchJID := func(j string) string {
		j = strings.TrimSpace(j)
		if j == "" {
			return ""
		}
		if batchLIDMap != nil {
			if pn := batchLIDMap[j]; pn != "" {
				return pn
			}
		}
		return j
	}
	if len(batchLIDMap) > 0 {
		for i := range b.Chats {
			if pn := resolveBatchJID(b.Chats[i].JID); pn != b.Chats[i].JID {
				if b.Chats[i].LID == "" {
					b.Chats[i].LID = b.Chats[i].JID
				}
				b.Chats[i].JID = pn
				if b.Chats[i].Phone == "" {
					b.Chats[i].Phone = phoneFromJID(pn)
				}
			}
		}
		for i := range b.Messages {
			b.Messages[i].ChatJID = resolveBatchJID(b.Messages[i].ChatJID)
			b.Messages[i].SenderJID = resolveBatchJID(b.Messages[i].SenderJID)
		}
		for i := range b.Contacts {
			if pn := resolveBatchJID(b.Contacts[i].JID); pn != b.Contacts[i].JID {
				if b.Contacts[i].LID == "" {
					b.Contacts[i].LID = b.Contacts[i].JID
				}
				b.Contacts[i].JID = pn
				if b.Contacts[i].Phone == "" {
					b.Contacts[i].Phone = phoneFromJID(pn)
				}
			}
		}
		for i := range b.Polls {
			b.Polls[i].ChatJID = resolveBatchJID(b.Polls[i].ChatJID)
			b.Polls[i].CreatorJID = resolveBatchJID(b.Polls[i].CreatorJID)
		}
		for i := range b.PollVotes {
			b.PollVotes[i].ChatJID = resolveBatchJID(b.PollVotes[i].ChatJID)
			b.PollVotes[i].VoterJID = resolveBatchJID(b.PollVotes[i].VoterJID)
		}
		for i := range b.Reactions {
			b.Reactions[i].ChatJID = resolveBatchJID(b.Reactions[i].ChatJID)
			b.Reactions[i].SenderJID = resolveBatchJID(b.Reactions[i].SenderJID)
		}
	}

	if len(b.Chats) > 0 {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO chats(jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration, updated_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, EXISTS(SELECT 1 FROM blocked_chats WHERE jid = ?), ?, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				name = CASE
					WHEN excluded.name != '' AND (
						chats.is_group != 0 OR excluded.is_group != 0
						OR chats.name IN ('', chats.jid, chats.phone, '+' || chats.phone)
						OR NOT EXISTS(SELECT 1 FROM contacts ct WHERE ct.jid = chats.jid AND ct.full_name != '')
					) THEN excluded.name
					ELSE chats.name
				END,
				phone = CASE WHEN excluded.phone != '' THEN excluded.phone ELSE chats.phone END,
				lid = CASE WHEN excluded.lid != '' THEN excluded.lid ELSE chats.lid END,
				is_group = CASE WHEN excluded.is_group != 0 THEN excluded.is_group ELSE chats.is_group END,
				is_business = CASE WHEN excluded.is_business != 0 THEN 1 ELSE chats.is_business END,
				unread_count = CASE
					WHEN excluded.unread_count >= 0 AND (chats.last_message_at = 0 OR excluded.last_message_at >= chats.last_message_at)
					THEN excluded.unread_count
					ELSE chats.unread_count
				END,
				archived = CASE
					WHEN excluded.archived >= 0 AND (chats.last_message_at = 0 OR excluded.last_message_at >= chats.last_message_at)
					THEN excluded.archived
					ELSE chats.archived
				END,
				pinned = CASE WHEN excluded.pinned != 0 THEN 1 ELSE chats.pinned END,
				muted_until = CASE
					WHEN chats.muted_until = -1 OR excluded.muted_until = -1 THEN -1
					WHEN excluded.muted_until > chats.muted_until THEN excluded.muted_until
					ELSE chats.muted_until
				END,
				blocked = CASE WHEN chats.blocked != 0 OR excluded.blocked != 0 THEN 1 ELSE 0 END,
				last_message_at = CASE WHEN excluded.last_message_at > chats.last_message_at THEN excluded.last_message_at ELSE chats.last_message_at END,
				last_message_preview = CASE WHEN excluded.last_message_at >= chats.last_message_at AND excluded.last_message_preview != '' THEN excluded.last_message_preview ELSE chats.last_message_preview END,
				last_message_from_me = CASE WHEN excluded.last_message_at >= chats.last_message_at AND excluded.last_message_preview != '' THEN excluded.last_message_from_me ELSE chats.last_message_from_me END,
				ephemeral_expiration = CASE WHEN excluded.ephemeral_expiration > 0 THEN excluded.ephemeral_expiration ELSE chats.ephemeral_expiration END,
				updated_at = excluded.updated_at
		`)
		if err != nil {
			return err
		}
		for _, c := range b.Chats {
			if strings.TrimSpace(c.JID) == "" {
				continue
			}
			archVal := -1
			if c.Archived {
				archVal = 1
			} else if c.ArchivedSet {
				archVal = 0
			}
			if _, err := stmt.ExecContext(ctx, c.JID, c.Name, c.Phone, c.LID, boolInt(c.IsGroup), boolInt(c.IsBusiness), c.UnreadCount, archVal, boolInt(c.Pinned), c.MutedUntil, c.JID, c.LastMessageAt, c.LastMessageText, boolInt(c.LastMessageFromMe), int64(c.EphemeralExpiration), now); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
		// Normalize any newly inserted row that got archVal == -1 or unread_count == -1 to 0.
		_, _ = tx.ExecContext(ctx, `UPDATE chats SET archived = 0 WHERE archived < 0`)
		_, _ = tx.ExecContext(ctx, `UPDATE chats SET unread_count = 0 WHERE unread_count < 0`)
	}

	latestByChat := make(map[string]Message, 32)
	bizChats := make(map[string]bool)
	unreadDeltaByChat := make(map[string]int)
	unreadResetByChat := make(map[string]bool)
	if len(b.Messages) > 0 {
		mStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO messages(chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, media_direct_path, media_key, media_enc_sha256, media_sha256, media_file_length, transcript, reply_to_id, reply_sender, reply_preview, edited, starred, receipt_status)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(chat_jid, id) DO UPDATE SET
				sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE messages.sender_name END,
				msg_type = CASE
					WHEN messages.msg_type = 'deleted' THEN messages.msg_type
					WHEN excluded.msg_type = 'deleted' THEN 'deleted'
					WHEN messages.msg_type IN ('', 'unknown') AND excluded.msg_type != '' THEN excluded.msg_type
					ELSE messages.msg_type
				END,
				body = CASE
					WHEN messages.msg_type = 'deleted' THEN messages.body
					WHEN messages.edited != 0 AND excluded.edited = 0 THEN messages.body
					WHEN excluded.body != '' THEN excluded.body
					ELSE messages.body
				END,
				media_caption = CASE
					WHEN messages.msg_type = 'deleted' THEN messages.media_caption
					WHEN messages.edited != 0 AND excluded.edited = 0 THEN messages.media_caption
					WHEN excluded.media_caption != '' THEN excluded.media_caption
					ELSE messages.media_caption
				END,
				media_direct_path = CASE WHEN excluded.media_direct_path != '' THEN excluded.media_direct_path ELSE messages.media_direct_path END,
				media_key = CASE WHEN excluded.media_key IS NOT NULL AND length(excluded.media_key) > 0 THEN excluded.media_key ELSE messages.media_key END,
				media_enc_sha256 = CASE WHEN excluded.media_enc_sha256 IS NOT NULL AND length(excluded.media_enc_sha256) > 0 THEN excluded.media_enc_sha256 ELSE messages.media_enc_sha256 END,
				media_sha256 = CASE WHEN excluded.media_sha256 IS NOT NULL AND length(excluded.media_sha256) > 0 THEN excluded.media_sha256 ELSE messages.media_sha256 END,
				media_file_length = CASE WHEN excluded.media_file_length > 0 THEN excluded.media_file_length ELSE messages.media_file_length END,
				transcript = CASE WHEN excluded.transcript != '' THEN excluded.transcript ELSE messages.transcript END,
				reply_sender = CASE WHEN excluded.reply_sender != '' THEN excluded.reply_sender ELSE messages.reply_sender END,
				reply_preview = CASE WHEN excluded.reply_preview != '' THEN excluded.reply_preview ELSE messages.reply_preview END,
				edited = CASE WHEN excluded.edited != 0 THEN 1 ELSE messages.edited END,
				starred = CASE WHEN excluded.starred != 0 THEN 1 ELSE messages.starred END,
				receipt_status = CASE WHEN excluded.receipt_status != '' AND messages.receipt_status = '' THEN excluded.receipt_status ELSE messages.receipt_status END
		`)
		if err != nil {
			return err
		}
		cStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO chats(jid, name, phone, is_group, is_business, blocked, unread_count, last_message_at, last_message_preview, last_message_from_me, updated_at)
			VALUES(?, ?, ?, ?, ?, EXISTS(SELECT 1 FROM blocked_chats WHERE jid = ?), CASE WHEN ? > 0 THEN ? ELSE 0 END, ?, ?, ?, ?)
			ON CONFLICT(jid) DO UPDATE SET
				name = CASE WHEN chats.name = '' AND excluded.name != '' THEN excluded.name ELSE chats.name END,
				is_business = CASE WHEN excluded.is_business != 0 THEN 1 ELSE chats.is_business END,
				blocked = CASE WHEN chats.blocked != 0 OR excluded.blocked != 0 THEN 1 ELSE 0 END,
				unread_count = CASE WHEN ? < 0 THEN 0 WHEN ? > 0 THEN chats.unread_count + ? ELSE chats.unread_count END,
				last_message_at = CASE WHEN excluded.last_message_at > chats.last_message_at THEN excluded.last_message_at ELSE chats.last_message_at END,
				last_message_preview = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_preview ELSE chats.last_message_preview END,
				last_message_from_me = CASE WHEN excluded.last_message_at >= chats.last_message_at THEN excluded.last_message_from_me ELSE chats.last_message_from_me END,
				updated_at = excluded.updated_at
		`)
		if err != nil {
			_ = mStmt.Close()
			return err
		}
		var existsStmt *sql.Stmt
		if b.IncrementUnread {
			existsStmt, err = tx.PrepareContext(ctx, `SELECT 1 FROM messages WHERE chat_jid = ? AND id = ? LIMIT 1`)
			if err != nil {
				_ = mStmt.Close()
				_ = cStmt.Close()
				return err
			}
		}
		for _, m := range b.Messages {
			if strings.TrimSpace(m.ChatJID) == "" || strings.TrimSpace(m.ID) == "" {
				continue
			}
			isNewMsg := true
			if existsStmt != nil && !m.FromMe {
				var dummy int
				if existsStmt.QueryRowContext(ctx, m.ChatJID, m.ID).Scan(&dummy) == nil {
					isNewMsg = false
				}
			}
			receiptSt := m.ReceiptStatus
			if receiptSt == "" && m.FromMe {
				receiptSt = "sent"
			}
			if _, err := mStmt.ExecContext(ctx, m.ChatJID, m.ID, m.SenderJID, m.SenderName, boolInt(m.FromMe),
				m.Timestamp, m.MsgType, m.Body, m.MediaCaption, m.MediaMime, m.MediaFilename,
				m.MediaDirectPath, m.MediaKey, m.MediaEncSHA256, m.MediaSHA256, int64(m.MediaFileLength),
				m.Transcript, m.ReplyToID, m.ReplySender, m.ReplyPreview, boolInt(m.Edited), boolInt(m.Starred), receiptSt); err != nil {
				if existsStmt != nil {
					_ = existsStmt.Close()
				}
				_ = mStmt.Close()
				_ = cStmt.Close()
				return err
			}
			if m.MsgType == "template" && !m.FromMe && !strings.HasSuffix(m.ChatJID, "@g.us") {
				bizChats[m.ChatJID] = true
			}
			if b.IncrementUnread {
				if m.FromMe {
					unreadResetByChat[m.ChatJID] = true
					delete(unreadDeltaByChat, m.ChatJID)
				} else if isNewMsg && !unreadResetByChat[m.ChatJID] {
					unreadDeltaByChat[m.ChatJID]++
				}
			}
			if cur, ok := latestByChat[m.ChatJID]; !ok || m.Timestamp >= cur.Timestamp {
				latestByChat[m.ChatJID] = m
			}
		}
		if existsStmt != nil {
			_ = existsStmt.Close()
		}
		for chatJID, m := range latestByChat {
			// Read back post-conflict body/type so re-synced older versions of a deleted/edited
			// latest message never revert chats.last_message_preview.
			var storedType, storedBody, storedCap, storedTr string
			if tx.QueryRowContext(ctx, `SELECT msg_type, body, media_caption, transcript FROM messages WHERE chat_jid = ? AND id = ?`, chatJID, m.ID).
				Scan(&storedType, &storedBody, &storedCap, &storedTr) == nil {
				m.MsgType = storedType
				m.Body = storedBody
				m.MediaCaption = storedCap
				m.Transcript = storedTr
				latestByChat[chatJID] = m
			}
			isGroup := strings.HasSuffix(chatJID, "@g.us")
			phone := phoneFromJID(chatJID)
			chatName := m.ChatName
			if chatName == "" && !isGroup && !m.FromMe && m.SenderName != "" && !strings.Contains(m.SenderName, "@") {
				chatName = m.SenderName
			}
			delta := unreadDeltaByChat[chatJID]
			if unreadResetByChat[chatJID] {
				delta = -1
			}
			if _, err := cStmt.ExecContext(ctx, chatJID, chatName, phone, boolInt(isGroup), boolInt(bizChats[chatJID]), chatJID, delta, delta, m.Timestamp, messagePreview(m), boolInt(m.FromMe), now, delta, delta, delta); err != nil {
				_ = mStmt.Close()
				_ = cStmt.Close()
				return err
			}
		}
		_ = mStmt.Close()
		_ = cStmt.Close()
	}

	if len(b.Polls) > 0 {
		pStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO polls(chat_jid, msg_id, question, options_json, max_choices, creator_jid)
			VALUES(?, ?, ?, ?, ?, ?)
			ON CONFLICT(chat_jid, msg_id) DO UPDATE SET
				question = CASE WHEN excluded.question != '' THEN excluded.question ELSE polls.question END,
				options_json = CASE WHEN excluded.options_json != '[]' THEN excluded.options_json ELSE polls.options_json END,
				max_choices = CASE WHEN excluded.max_choices > 0 THEN excluded.max_choices ELSE polls.max_choices END,
				creator_jid = CASE WHEN excluded.creator_jid != '' THEN excluded.creator_jid ELSE polls.creator_jid END
		`)
		if err != nil {
			return err
		}
		for _, p := range b.Polls {
			if strings.TrimSpace(p.ChatJID) == "" || strings.TrimSpace(p.MsgID) == "" {
				continue
			}
			optsJSON := "[]"
			if len(p.Options) > 0 {
				if raw, mErr := json.Marshal(p.Options); mErr == nil {
					optsJSON = string(raw)
				}
			}
			if _, err := pStmt.ExecContext(ctx, p.ChatJID, p.MsgID, p.Question, optsJSON, p.MaxChoices, p.CreatorJID); err != nil {
				_ = pStmt.Close()
				return err
			}
		}
		_ = pStmt.Close()
	}

	if len(b.PollVotes) > 0 {
		vStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO poll_votes(chat_jid, poll_msg_id, voter_jid, voter_name, selected_json, updated_at)
			VALUES(?, ?, ?, ?, ?, ?)
			ON CONFLICT(chat_jid, poll_msg_id, voter_jid) DO UPDATE SET
				voter_name = CASE WHEN excluded.voter_name != '' AND excluded.voter_name NOT LIKE '%@%' THEN excluded.voter_name ELSE poll_votes.voter_name END,
				selected_json = CASE WHEN excluded.updated_at >= poll_votes.updated_at THEN excluded.selected_json ELSE poll_votes.selected_json END,
				updated_at = CASE WHEN excluded.updated_at >= poll_votes.updated_at THEN excluded.updated_at ELSE poll_votes.updated_at END
		`)
		if err != nil {
			return err
		}
		for _, v := range b.PollVotes {
			if strings.TrimSpace(v.ChatJID) == "" || strings.TrimSpace(v.PollMsgID) == "" || strings.TrimSpace(v.VoterJID) == "" {
				continue
			}
			selJSON := "[]"
			if len(v.Selected) > 0 {
				if raw, mErr := json.Marshal(v.Selected); mErr == nil {
					selJSON = string(raw)
				}
			}
			ts := v.UpdatedAt
			if ts <= 0 {
				ts = now
			}
			if _, err := vStmt.ExecContext(ctx, v.ChatJID, v.PollMsgID, v.VoterJID, v.VoterName, selJSON, ts); err != nil {
				_ = vStmt.Close()
				return err
			}
		}
		_ = vStmt.Close()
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
		fullStmt, err := tx.PrepareContext(ctx, `
			UPDATE chats SET name = ?, updated_at = ?
			WHERE jid = ? AND is_group = 0
		`)
		if err != nil {
			_ = cStmt.Close()
			return err
		}
		fallbackStmt, err := tx.PrepareContext(ctx, `
			UPDATE chats SET name = ?, updated_at = ?
			WHERE jid = ? AND is_group = 0 AND (name = '' OR name = jid OR name = phone OR name = '+' || phone OR name LIKE '%∙∙%')
		`)
		if err != nil {
			_ = cStmt.Close()
			_ = fullStmt.Close()
			return err
		}
		bizStmt, err := tx.PrepareContext(ctx, `
			UPDATE chats SET is_business = 1, updated_at = ?
			WHERE jid = ? AND is_group = 0
		`)
		if err != nil {
			_ = cStmt.Close()
			_ = fullStmt.Close()
			_ = fallbackStmt.Close()
			return err
		}
		for _, c := range b.Contacts {
			if strings.TrimSpace(c.JID) == "" {
				continue
			}
			if _, err := cStmt.ExecContext(ctx, c.JID, c.Phone, c.LID, c.FullName, c.PushName, c.BusinessName, now); err != nil {
				_ = cStmt.Close()
				_ = fullStmt.Close()
				_ = fallbackStmt.Close()
				_ = bizStmt.Close()
				return err
			}
			if c.BusinessName != "" {
				_, _ = bizStmt.ExecContext(ctx, now, c.JID)
			}
			if c.FullName != "" {
				_, _ = fullStmt.ExecContext(ctx, c.FullName, now, c.JID)
			} else if disp := c.DisplayName(); disp != "" && disp != c.JID {
				_, _ = fallbackStmt.ExecContext(ctx, disp, now, c.JID)
			}
		}
		_ = cStmt.Close()
		_ = fullStmt.Close()
		_ = fallbackStmt.Close()
		_ = bizStmt.Close()
	}

	var updatedCounts map[string]int
	if len(latestByChat) == 1 {
		updatedCounts = make(map[string]int, 1)
		for chatJID := range latestByChat {
			var cnt int
			if tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE chat_jid = ?`, chatJID).Scan(&cnt) == nil {
				updatedCounts[chatJID] = cnt
			}
		}
	} else if len(latestByChat) > 1 {
		updatedCounts = make(map[string]int, len(latestByChat))
		ph := make([]string, 0, len(latestByChat))
		cArgs := make([]any, 0, len(latestByChat))
		for chatJID := range latestByChat {
			ph = append(ph, "?")
			cArgs = append(cArgs, chatJID)
		}
		if rows, qErr := tx.QueryContext(ctx, `SELECT chat_jid, COUNT(*) FROM messages WHERE chat_jid IN (`+strings.Join(ph, ",")+`) GROUP BY chat_jid`, cArgs...); qErr == nil {
			for rows.Next() {
				var cj string
				var cnt int
				if rows.Scan(&cj, &cnt) == nil {
					updatedCounts[cj] = cnt
				}
			}
			_ = rows.Close()
		}
	}

	var rxChatsTouched []string
	if len(b.Reactions) > 0 {
		rInsStmt, err := tx.PrepareContext(ctx, `
			INSERT INTO reactions(chat_jid, target_msg_id, sender_jid, sender_name, emoji, timestamp)
			VALUES(?, ?, ?, ?, ?, ?)
			ON CONFLICT(chat_jid, target_msg_id, sender_jid) DO UPDATE SET
				sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE reactions.sender_name END,
				emoji = excluded.emoji,
				timestamp = CASE WHEN excluded.timestamp >= reactions.timestamp THEN excluded.timestamp ELSE reactions.timestamp END
		`)
		if err != nil {
			return err
		}
		rDelStmt, err := tx.PrepareContext(ctx, `DELETE FROM reactions WHERE chat_jid = ? AND target_msg_id = ? AND sender_jid = ?`)
		if err != nil {
			_ = rInsStmt.Close()
			return err
		}
		for _, r := range b.Reactions {
			chatJID := d.ResolveLID(strings.TrimSpace(r.ChatJID))
			targetID := strings.TrimSpace(r.TargetMsgID)
			senderJID := d.ResolveLID(strings.TrimSpace(r.SenderJID))
			if chatJID == "" || targetID == "" || senderJID == "" {
				continue
			}
			emoji := strings.TrimSpace(r.Emoji)
			if emoji == "" {
				_, _ = rDelStmt.ExecContext(ctx, chatJID, targetID, senderJID)
			} else {
				ts := r.Timestamp
				if ts <= 0 {
					ts = now
				}
				if _, err := rInsStmt.ExecContext(ctx, chatJID, targetID, senderJID, r.SenderName, emoji, ts); err == nil {
					rxChatsTouched = append(rxChatsTouched, chatJID)
				}
			}
		}
		_ = rInsStmt.Close()
		_ = rDelStmt.Close()
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	// Update in-memory caches immediately in the same order: LIDs -> Chats -> Messages -> Contacts.
	d.mu.Lock()
	for chatJID, cnt := range updatedCounts {
		prev := d.msgCounts[chatJID]
		d.msgCounts[chatJID] = cnt
		d.totalMsgs.Add(int64(cnt - prev))
	}
	for _, cj := range rxChatsTouched {
		d.chatsWithReactions[cj] = true
	}
	for _, pair := range b.LIDs {
		if pair[0] != "" && pair[1] != "" {
			d.lids[pair[0]] = pair[1]
		}
	}
	for _, c := range b.Chats {
		if strings.TrimSpace(c.JID) == "" {
			continue
		}
		cur, existed := d.chatsByJID[c.JID]
		prevLastAt := cur.LastMessageAt
		cur.JID = c.JID
		if c.Name != "" {
			ct := d.contactsByJID[c.JID]
			isGrp := cur.IsGroup || c.IsGroup
			isPlaceholderName := cur.Name == "" || cur.Name == cur.JID || cur.Name == cur.Phone || cur.Name == "+"+cur.Phone
			if isGrp || isPlaceholderName || ct.FullName == "" {
				cur.Name = c.Name
			}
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
		if c.IsBusiness {
			cur.IsBusiness = true
		}
		if c.UnreadCount >= 0 && (!existed || prevLastAt == 0 || c.LastMessageAt >= prevLastAt) {
			cur.UnreadCount = c.UnreadCount
		}
		if !existed || prevLastAt == 0 || c.LastMessageAt >= prevLastAt {
			if c.Archived {
				cur.Archived = true
			} else if c.ArchivedSet {
				cur.Archived = false
			}
		}
		if c.Pinned {
			cur.Pinned = true
		}
		if cur.MutedUntil == -1 || c.MutedUntil == -1 {
			cur.MutedUntil = -1
		} else if c.MutedUntil > cur.MutedUntil {
			cur.MutedUntil = c.MutedUntil
		}
		if c.EphemeralExpiration > 0 {
			cur.EphemeralExpiration = c.EphemeralExpiration
		}
		if !existed {
			cur.LastMessageAt = c.LastMessageAt
			cur.LastMessageText = c.LastMessageText
			cur.LastMessageFromMe = c.LastMessageFromMe
		} else if c.LastMessageAt >= cur.LastMessageAt {
			if c.LastMessageAt > cur.LastMessageAt {
				cur.LastMessageAt = c.LastMessageAt
			}
			if c.LastMessageText != "" {
				cur.LastMessageText = c.LastMessageText
				cur.LastMessageFromMe = c.LastMessageFromMe
			}
		}
		cur.Blocked = d.blocked[c.JID] || d.blocked[canonicalJIDKey(c.JID)]
		d.chatsByJID[c.JID] = cur
	}
	for chatJID, m := range latestByChat {
		cur := d.chatsByJID[chatJID]
		cur.JID = chatJID
		cur.IsGroup = strings.HasSuffix(chatJID, "@g.us")
		if bizChats[chatJID] {
			cur.IsBusiness = true
		}
		if unreadResetByChat[chatJID] {
			cur.UnreadCount = 0
		} else if delta := unreadDeltaByChat[chatJID]; delta > 0 {
			cur.UnreadCount += delta
		}
		if cur.Phone == "" {
			cur.Phone = phoneFromJID(chatJID)
		}
		if cur.Name == "" {
			if m.ChatName != "" {
				cur.Name = m.ChatName
			} else if !cur.IsGroup && !m.FromMe && m.SenderName != "" && !strings.Contains(m.SenderName, "@") {
				cur.Name = m.SenderName
			}
		}
		if m.Timestamp >= cur.LastMessageAt {
			cur.LastMessageAt = m.Timestamp
			cur.LastMessageText = messagePreview(m)
			cur.LastMessageFromMe = m.FromMe
		}
		cur.Blocked = d.blocked[chatJID] || d.blocked[canonicalJIDKey(chatJID)]
		d.chatsByJID[chatJID] = cur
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
		if ch, ok := d.chatsByJID[c.JID]; ok && !ch.IsGroup {
			if cur.BusinessName != "" {
				ch.IsBusiness = true
			}
			if cur.FullName != "" {
				ch.Name = cur.FullName
				d.chatsByJID[c.JID] = ch
			} else if ch.Name == "" || ch.Name == ch.JID || ch.Name == ch.Phone || ch.Name == "+"+ch.Phone || strings.Contains(ch.Name, "∙∙") {
				if disp := cur.DisplayName(); disp != "" && disp != ch.JID {
					ch.Name = disp
					d.chatsByJID[c.JID] = ch
				}
			} else if cur.BusinessName != "" {
				d.chatsByJID[c.JID] = ch
			}
		}
	}
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
	if len(mergedLIDs) > 0 {
		d.syncMergedLIDsCache(ctx, mergedLIDs)
	}
	return nil
}

// BackfillChatNames populates missing or raw-JID DM chat names from contacts and incoming messages.
func (d *DB) BackfillChatNames(ctx context.Context) error {
	now := time.Now().Unix()
	if _, err := d.w.ExecContext(ctx, `
		UPDATE chats
		SET name = (
			SELECT COALESCE(NULLIF(ct.full_name,''), NULLIF(ct.business_name,''), NULLIF(ct.push_name,''))
			FROM contacts ct WHERE ct.jid = chats.jid
		), updated_at = ?
		WHERE is_group = 0
		  AND EXISTS (
			SELECT 1 FROM contacts ct
			WHERE ct.jid = chats.jid
			  AND (ct.full_name != '' OR ((chats.name IN ('', chats.jid, chats.phone, '+' || chats.phone) OR chats.name LIKE '%∙∙%') AND (ct.business_name != '' OR ct.push_name != '')))
		  )
	`, now); err != nil {
		return err
	}
	if _, err := d.w.ExecContext(ctx, `
		UPDATE chats
		SET name = (
			SELECT m.sender_name FROM messages m
			WHERE m.chat_jid = chats.jid
			  AND m.from_me = 0
			  AND m.sender_name NOT IN ('', 'Me', m.sender_jid)
			  AND m.sender_name NOT LIKE '%@%'
			ORDER BY m.timestamp DESC LIMIT 1
		), updated_at = ?
		WHERE is_group = 0
		  AND (name IN ('', jid, phone, '+' || phone) OR name LIKE '%∙∙%')
		  AND EXISTS (
			SELECT 1 FROM messages m
			WHERE m.chat_jid = chats.jid
			  AND m.from_me = 0
			  AND m.sender_name NOT IN ('', 'Me', m.sender_jid)
			  AND m.sender_name NOT LIKE '%@%'
		  )
	`, now); err != nil {
		return err
	}
	return nil
}

func (d *DB) Stats(_ context.Context) Stats {
	d.mu.RLock()
	st := Stats{
		Chats:        len(d.chatsByJID),
		Messages:     int(d.totalMsgs.Load()),
		Contacts:     len(d.contactsByJID),
		BlockedChats: len(d.blocked),
	}
	d.mu.RUnlock()
	return st
}

// ChatMessageCount returns the exact cached message count for a chat in O(1) without SQLite I/O.
func (d *DB) ChatMessageCount(chatJID string) int {
	resolved := d.ResolveLID(chatJID)
	d.mu.RLock()
	cnt := d.msgCounts[resolved]
	d.mu.RUnlock()
	return cnt
}

// ChatName returns the cached display name for a JID in O(1) with zero allocations.
func (d *DB) ChatName(jid string) string {
	resolved := d.ResolveLID(jid)
	d.mu.RLock()
	name := d.chatsByJID[resolved].Name
	if name == "" {
		if ct, ok := d.contactsByJID[resolved]; ok {
			name = ct.DisplayName()
		}
	}
	d.mu.RUnlock()
	return name
}

func (d *DB) chatNameCached(jid string) string {
	d.mu.RLock()
	name := d.chatsByJID[jid].Name
	d.mu.RUnlock()
	return name
}

func (d *DB) GetChat(ctx context.Context, jid string) (*Chat, error) {
	resolved := d.ResolveLID(jid)
	ephExpr := "ephemeral_expiration"
	if !d.hasEphemeralCol {
		ephExpr = "0"
	}
	row := d.r.QueryRowContext(ctx, `
		SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, `+ephExpr+`
		FROM chats WHERE jid = ? OR lid = ? LIMIT 1
	`, resolved, jid)
	var c Chat
	var isGroup, isBiz, archived, pinned, blocked, fromMe int
	var eph int64
	if err := row.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &isBiz, &c.UnreadCount, &archived, &pinned, &c.MutedUntil, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe, &eph); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	c.IsGroup, c.IsBusiness, c.Archived, c.Pinned, c.Blocked, c.LastMessageFromMe = isGroup != 0, isBiz != 0, archived != 0, pinned != 0, blocked != 0, fromMe != 0
	if eph > 0 {
		c.EphemeralExpiration = uint32(eph)
	}
	return &c, nil
}

// GetMessage returns a single message including encrypted media download pointers.
func (d *DB) GetMessage(ctx context.Context, chatJID, msgID string) (*Message, error) {
	resolved := d.ResolveLID(chatJID)
	row := d.r.QueryRowContext(ctx, `
		SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body,
		       media_caption, media_mime, media_filename, media_direct_path, media_key,
		       media_enc_sha256, media_sha256, media_file_length, transcript, reply_to_id,
		       reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept
		FROM messages WHERE chat_jid = ? AND id = ? LIMIT 1
	`, resolved, strings.TrimSpace(msgID))
	var m Message
	var fromMe, edited, starred, kept int
	var fileLen int64
	if err := row.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
		&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename,
		&m.MediaDirectPath, &m.MediaKey, &m.MediaEncSHA256, &m.MediaSHA256, &fileLen,
		&m.Transcript, &m.ReplyToID, &m.ReplySender, &m.ReplyPreview, &edited, &m.OriginalBody, &starred, &m.ReceiptStatus, &m.PinnedUntil, &kept); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	m.FromMe = fromMe != 0
	m.Edited = edited != 0
	m.Starred = starred != 0
	m.Kept = kept != 0
	if fileLen > 0 {
		m.MediaFileLength = uint64(fileLen)
	}
	d.resolveMessageDisplay(&m)
	return &m, nil
}

// LatestMessage returns the most recent synced message in a chat (anchor for delete/clear chat appstate).
func (d *DB) LatestMessage(ctx context.Context, chatJID string) (*Message, error) {
	resolved := d.ResolveLID(chatJID)
	row := d.r.QueryRowContext(ctx, `
		SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body
		FROM messages WHERE chat_jid = ?
		ORDER BY timestamp DESC, id DESC LIMIT 1
	`, resolved)
	var m Message
	var fromMe int
	if err := row.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp, &m.MsgType, &m.Body); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	m.FromMe = fromMe != 0
	return &m, nil
}

// OldestMessage returns the oldest synced message in a chat (anchor for on-demand history backfill).
func (d *DB) OldestMessage(ctx context.Context, chatJID string) (*Message, error) {
	resolved := d.ResolveLID(chatJID)
	row := d.r.QueryRowContext(ctx, `
		SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body
		FROM messages WHERE chat_jid = ?
		ORDER BY timestamp ASC, id ASC LIMIT 1
	`, resolved)
	var m Message
	var fromMe int
	if err := row.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp, &m.MsgType, &m.Body); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	m.FromMe = fromMe != 0
	return &m, nil
}

func (d *DB) UpdateMessageBody(ctx context.Context, chatJID, msgID, newBody string) error {
	resolved := d.ResolveLID(chatJID)
	if _, err := d.w.ExecContext(ctx, `
		UPDATE messages
		SET original_body = CASE
				WHEN original_body = '' AND ((msg_type = 'text' AND body != '' AND body != ?) OR (msg_type != 'text' AND media_caption != '' AND media_caption != ?))
				THEN CASE WHEN msg_type = 'text' THEN body ELSE media_caption END
				ELSE original_body
			END,
			edited = 1,
			body = CASE WHEN msg_type = 'text' THEN ? ELSE body END,
		    media_caption = CASE WHEN msg_type != 'text' THEN ? ELSE media_caption END
		WHERE chat_jid = ? AND id = ? AND msg_type != 'deleted'
	`, newBody, newBody, newBody, newBody, resolved, msgID); err != nil {
		return err
	}
	d.refreshChatPreviewIfLatest(ctx, resolved, msgID)
	return nil
}

func (d *DB) MarkMessageDeleted(ctx context.Context, chatJID, msgID string) error {
	return d.markMessageDeletedWithLabel(ctx, chatJID, msgID, "[deleted]")
}

// MarkMessageDeletedForMe preserves a deleted-for-me message's prior content in original_body
// and marks it as '[deleted for me]' instead of dropping the row from local history.
func (d *DB) MarkMessageDeletedForMe(ctx context.Context, chatJID, msgID string) error {
	return d.markMessageDeletedWithLabel(ctx, chatJID, msgID, "[deleted for me]")
}

func (d *DB) markMessageDeletedWithLabel(ctx context.Context, chatJID, msgID, label string) error {
	resolved := d.ResolveLID(chatJID)
	msgID = strings.TrimSpace(msgID)
	if resolved == "" || msgID == "" {
		return nil
	}
	if _, err := d.w.ExecContext(ctx, `
		UPDATE messages
		SET original_body = CASE
				WHEN msg_type = 'deleted' THEN original_body
				WHEN body != '' AND body NOT IN ('[deleted]', '[deleted for me]') THEN
					CASE
						WHEN original_body != '' AND original_body != body THEN body || ' (originally: ' || original_body || ')'
						WHEN msg_type NOT IN ('', 'text') THEN '[' || msg_type || '] ' || body
						ELSE body
					END
				WHEN media_caption != '' THEN
					CASE
						WHEN original_body != '' AND original_body != media_caption THEN '[' || msg_type || '] ' || media_caption || ' (originally: ' || original_body || ')'
						ELSE '[' || msg_type || '] ' || media_caption
					END
				WHEN media_filename != '' THEN '[' || msg_type || ': ' || media_filename || ']'
				WHEN transcript != '' THEN '[' || msg_type || '] ' || transcript
				WHEN msg_type NOT IN ('', 'text', 'deleted') THEN '[' || msg_type || ']'
				ELSE original_body
			END,
			body = CASE WHEN msg_type = 'deleted' AND body = '[deleted]' THEN body ELSE ? END,
			media_caption = '',
			msg_type = 'deleted'
		WHERE chat_jid = ? AND id = ?
	`, label, resolved, msgID); err != nil {
		return err
	}
	d.refreshChatPreviewIfLatest(ctx, resolved, msgID)
	return nil
}

// UpdateMessageTranscript stores a local voice-note/audio transcript (automatically indexed in FTS5).
func (d *DB) UpdateMessageTranscript(ctx context.Context, chatJID, msgID, transcript string) error {
	resolved := d.ResolveLID(chatJID)
	if _, err := d.w.ExecContext(ctx, `UPDATE messages SET transcript = ? WHERE chat_jid = ? AND id = ?`, strings.TrimSpace(transcript), resolved, msgID); err != nil {
		return err
	}
	d.refreshChatPreviewIfLatest(ctx, resolved, msgID)
	return nil
}

// refreshChatPreviewIfLatest updates chats.last_message_preview (SQLite + cache) when an edit or
// revoke modifies the most recent message in a chat.
func (d *DB) refreshChatPreviewIfLatest(ctx context.Context, resolvedChatJID, msgID string) {
	var latestID string
	var m Message
	if err := d.r.QueryRowContext(ctx, `
		SELECT id, msg_type, body, media_caption, transcript
		FROM messages WHERE chat_jid = ?
		ORDER BY timestamp DESC, id DESC LIMIT 1
	`, resolvedChatJID).Scan(&latestID, &m.MsgType, &m.Body, &m.MediaCaption, &m.Transcript); err != nil || latestID != msgID {
		return
	}
	prev := messagePreview(m)
	_, _ = d.w.ExecContext(ctx, `UPDATE chats SET last_message_preview = ?, updated_at = ? WHERE jid = ?`, prev, time.Now().Unix(), resolvedChatJID)
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolvedChatJID]; ok {
		ch.LastMessageText = prev
		d.chatsByJID[resolvedChatJID] = ch
		d.rebuildDirIndexLocked()
	}
	d.mu.Unlock()
}

func (d *DB) SetChatArchived(ctx context.Context, jid string, archived bool) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	if _, err := d.w.ExecContext(ctx, `UPDATE chats SET archived = ?, updated_at = ? WHERE jid = ?`, boolInt(archived), now, resolved); err != nil {
		return err
	}
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.Archived = archived
		d.chatsByJID[resolved] = ch
		d.updateDirEntryInPlaceLocked(resolved, ch)
	}
	d.mu.Unlock()
	return nil
}

func (d *DB) SetChatUnread(ctx context.Context, jid string, unread int) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	if _, err := d.w.ExecContext(ctx, `UPDATE chats SET unread_count = ?, updated_at = ? WHERE jid = ?`, unread, now, resolved); err != nil {
		return err
	}
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.UnreadCount = unread
		d.chatsByJID[resolved] = ch
		d.updateDirEntryInPlaceLocked(resolved, ch)
	}
	d.mu.Unlock()
	return nil
}

func (d *DB) SetChatMuted(ctx context.Context, jid string, mutedUntil int64) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	if _, err := d.w.ExecContext(ctx, `UPDATE chats SET muted_until = ?, updated_at = ? WHERE jid = ?`, mutedUntil, now, resolved); err != nil {
		return err
	}
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.MutedUntil = mutedUntil
		d.chatsByJID[resolved] = ch
		d.updateDirEntryInPlaceLocked(resolved, ch)
	}
	d.mu.Unlock()
	return nil
}

func (d *DB) SetChatPinned(ctx context.Context, jid string, pinned bool) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	if _, err := d.w.ExecContext(ctx, `UPDATE chats SET pinned = ?, updated_at = ? WHERE jid = ?`, boolInt(pinned), now, resolved); err != nil {
		return err
	}
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.Pinned = pinned
		d.chatsByJID[resolved] = ch
		d.updateDirEntryInPlaceLocked(resolved, ch)
	}
	d.mu.Unlock()
	return nil
}

// SetChatEphemeral persists a chat's disappearing-messages expiration timer in seconds (0 = off).
func (d *DB) SetChatEphemeral(ctx context.Context, chatJID string, seconds uint32) error {
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	if resolved == "" {
		return nil
	}
	now := time.Now().Unix()
	phone := phoneFromJID(resolved)
	isGroup := strings.HasSuffix(resolved, "@g.us")
	if _, err := d.w.ExecContext(ctx, `
		INSERT INTO chats(jid, phone, is_group, blocked, ephemeral_expiration, updated_at)
		VALUES(?, ?, ?, EXISTS(SELECT 1 FROM blocked_chats WHERE jid = ?), ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			ephemeral_expiration = excluded.ephemeral_expiration,
			updated_at = excluded.updated_at
	`, resolved, phone, boolInt(isGroup), resolved, int64(seconds), now); err != nil {
		return err
	}
	d.mu.Lock()
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.EphemeralExpiration = seconds
		d.chatsByJID[resolved] = ch
		d.updateDirEntryInPlaceLocked(resolved, ch)
	} else {
		d.chatsByJID[resolved] = Chat{
			JID:                 resolved,
			Phone:               phone,
			IsGroup:             isGroup,
			Blocked:             d.blocked[resolved] || d.blocked[canonicalJIDKey(resolved)],
			EphemeralExpiration: seconds,
		}
		d.rebuildDirIndexLocked()
	}
	d.mu.Unlock()
	return nil
}

// ChatEphemeralExpiration returns the cached disappearing-message timer (seconds) for chatJID.
func (d *DB) ChatEphemeralExpiration(chatJID string) uint32 {
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	if resolved == "" {
		return 0
	}
	d.mu.RLock()
	exp := d.chatsByJID[resolved].EphemeralExpiration
	d.mu.RUnlock()
	return exp
}

func (d *DB) SetMessageStarred(ctx context.Context, chatJID, msgID string, starred bool) error {
	resolved := d.ResolveLID(chatJID)
	_, err := d.w.ExecContext(ctx, `UPDATE messages SET starred = ? WHERE chat_jid = ? AND id = ?`, boolInt(starred), resolved, strings.TrimSpace(msgID))
	return err
}

func receiptRank(status string) int {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "sent":
		return 1
	case "delivered":
		return 2
	case "read":
		return 3
	case "played":
		return 4
	default:
		return 0
	}
}

// UpdateReceiptStatus monotonically advances delivery/read/played status for outgoing messages.
func (d *DB) UpdateReceiptStatus(ctx context.Context, chatJID string, msgIDs []string, status string) error {
	rank := receiptRank(status)
	if rank == 0 || len(msgIDs) == 0 {
		return nil
	}
	resolved := d.ResolveLID(chatJID)
	status = strings.ToLower(strings.TrimSpace(status))
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx, `
		UPDATE messages SET receipt_status = ?
		WHERE chat_jid = ? AND id = ? AND (
			CASE receipt_status
				WHEN 'played' THEN 4
				WHEN 'read' THEN 3
				WHEN 'delivered' THEN 2
				WHEN 'sent' THEN 1
				ELSE 0
			END
		) < ?
	`)
	if err != nil {
		return err
	}
	for _, id := range msgIDs {
		if id = strings.TrimSpace(id); id != "" {
			if _, err := stmt.ExecContext(ctx, status, resolved, id, rank); err != nil {
				_ = stmt.Close()
				return err
			}
		}
	}
	_ = stmt.Close()
	return tx.Commit()
}

// DeleteChatLocal removes a chat and all of its synced messages/polls/reactions/labels
// plus pending scheduled messages and chat-scoped auto-reply rules from local SQLite and caches.
// Privacy firewall entries in blocked_chats are intentionally preserved (only CLI unblock removes them).
func (d *DB) DeleteChatLocal(ctx context.Context, jid string) error {
	resolved := d.ResolveLID(jid)
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range []string{
		`DELETE FROM message_receipts WHERE chat_jid = ?`,
		`DELETE FROM event_responses WHERE chat_jid = ?`,
		`DELETE FROM reactions WHERE chat_jid = ?`,
		`DELETE FROM label_associations WHERE chat_jid = ?`,
		`DELETE FROM poll_votes WHERE chat_jid = ?`,
		`DELETE FROM polls WHERE chat_jid = ?`,
		`DELETE FROM scheduled_messages WHERE chat_jid = ? AND status = 'pending'`,
		`DELETE FROM auto_reply_rules WHERE chat_jid = ?`,
		`DELETE FROM messages WHERE chat_jid = ?`,
		`DELETE FROM chats WHERE jid = ?`,
	} {
		if _, err := tx.ExecContext(ctx, q, resolved); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	d.mu.Lock()
	if prev := d.msgCounts[resolved]; prev > 0 {
		d.totalMsgs.Add(-int64(prev))
	}
	delete(d.msgCounts, resolved)
	delete(d.chatsWithReactions, resolved)
	delete(d.chatsByJID, resolved)
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
	return nil
}

// ClearChatLocal removes all synced messages/polls/reactions in a chat while keeping the chat row intact.
func (d *DB) ClearChatLocal(ctx context.Context, jid string) error {
	resolved := d.ResolveLID(jid)
	now := time.Now().Unix()
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range []string{
		`DELETE FROM message_receipts WHERE chat_jid = ?`,
		`DELETE FROM event_responses WHERE chat_jid = ?`,
		`DELETE FROM reactions WHERE chat_jid = ?`,
		`DELETE FROM poll_votes WHERE chat_jid = ?`,
		`DELETE FROM polls WHERE chat_jid = ?`,
		`DELETE FROM messages WHERE chat_jid = ?`,
	} {
		if _, err := tx.ExecContext(ctx, q, resolved); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE chats SET last_message_at = 0, last_message_preview = '', last_message_from_me = 0, unread_count = 0, updated_at = ? WHERE jid = ?`, now, resolved); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	d.mu.Lock()
	if prev := d.msgCounts[resolved]; prev > 0 {
		d.totalMsgs.Add(-int64(prev))
	}
	delete(d.msgCounts, resolved)
	delete(d.chatsWithReactions, resolved)
	if ch, ok := d.chatsByJID[resolved]; ok {
		ch.LastMessageAt = 0
		ch.LastMessageText = ""
		ch.LastMessageFromMe = false
		ch.UnreadCount = 0
		d.chatsByJID[resolved] = ch
		d.rebuildDirIndexLocked()
	}
	d.mu.Unlock()
	return nil
}

// DeleteMessageLocal removes a single message (e.g. delete-for-me) and refreshes the chat preview.
func (d *DB) DeleteMessageLocal(ctx context.Context, chatJID, msgID string) error {
	resolved := d.ResolveLID(chatJID)
	msgID = strings.TrimSpace(msgID)
	if resolved == "" || msgID == "" {
		return nil
	}
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, _ = tx.ExecContext(ctx, `DELETE FROM message_receipts WHERE chat_jid = ? AND msg_id = ?`, resolved, msgID)
	_, _ = tx.ExecContext(ctx, `DELETE FROM event_responses WHERE chat_jid = ? AND event_msg_id = ?`, resolved, msgID)
	_, _ = tx.ExecContext(ctx, `DELETE FROM reactions WHERE chat_jid = ? AND target_msg_id = ?`, resolved, msgID)
	_, _ = tx.ExecContext(ctx, `DELETE FROM label_associations WHERE chat_jid = ? AND msg_id = ?`, resolved, msgID)
	delRes, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE chat_jid = ? AND id = ?`, resolved, msgID)
	if err != nil {
		return err
	}
	deletedN, _ := delRes.RowsAffected()
	if err := tx.Commit(); err != nil {
		return err
	}
	if deletedN > 0 {
		d.mu.Lock()
		if cur := d.msgCounts[resolved]; cur > 0 {
			d.msgCounts[resolved] = cur - int(deletedN)
			if d.msgCounts[resolved] < 0 {
				d.msgCounts[resolved] = 0
			}
		}
		d.totalMsgs.Add(-deletedN)
		d.mu.Unlock()
	}
	var m Message
	var fromMe int
	var lastTS int64
	if err := d.r.QueryRowContext(ctx, `
		SELECT timestamp, from_me, msg_type, body, media_caption, transcript
		FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC, id DESC LIMIT 1
	`, resolved).Scan(&lastTS, &fromMe, &m.MsgType, &m.Body, &m.MediaCaption, &m.Transcript); err == nil {
		prev := messagePreview(m)
		_, _ = d.w.ExecContext(ctx, `UPDATE chats SET last_message_at = ?, last_message_preview = ?, last_message_from_me = ?, updated_at = ? WHERE jid = ?`, lastTS, prev, fromMe, time.Now().Unix(), resolved)
		d.mu.Lock()
		if ch, ok := d.chatsByJID[resolved]; ok {
			ch.LastMessageAt = lastTS
			ch.LastMessageText = prev
			ch.LastMessageFromMe = fromMe != 0
			d.chatsByJID[resolved] = ch
			d.rebuildDirIndexLocked()
		}
		d.mu.Unlock()
	} else if err == sql.ErrNoRows {
		_, _ = d.w.ExecContext(ctx, `UPDATE chats SET last_message_at = 0, last_message_preview = '', last_message_from_me = 0, updated_at = ? WHERE jid = ?`, time.Now().Unix(), resolved)
		d.mu.Lock()
		if ch, ok := d.chatsByJID[resolved]; ok {
			ch.LastMessageAt = 0
			ch.LastMessageText = ""
			ch.LastMessageFromMe = false
			d.chatsByJID[resolved] = ch
			d.rebuildDirIndexLocked()
		}
		d.mu.Unlock()
	}
	return nil
}

// UpsertReaction stores or removes (when Emoji == "") a reaction on a message.
func (d *DB) UpsertReaction(ctx context.Context, r Reaction) error {
	chatJID := d.ResolveLID(strings.TrimSpace(r.ChatJID))
	targetID := strings.TrimSpace(r.TargetMsgID)
	senderJID := d.ResolveLID(strings.TrimSpace(r.SenderJID))
	if chatJID == "" || targetID == "" || senderJID == "" {
		return nil
	}
	emoji := strings.TrimSpace(r.Emoji)
	if emoji == "" {
		_, err := d.w.ExecContext(ctx, `DELETE FROM reactions WHERE chat_jid = ? AND target_msg_id = ? AND sender_jid = ?`, chatJID, targetID, senderJID)
		return err
	}
	ts := r.Timestamp
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO reactions(chat_jid, target_msg_id, sender_jid, sender_name, emoji, timestamp)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, target_msg_id, sender_jid) DO UPDATE SET
			sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE reactions.sender_name END,
			emoji = excluded.emoji,
			timestamp = CASE WHEN excluded.timestamp >= reactions.timestamp THEN excluded.timestamp ELSE reactions.timestamp END
	`, chatJID, targetID, senderJID, r.SenderName, emoji, ts)
	if err == nil {
		d.mu.Lock()
		d.chatsWithReactions[chatJID] = true
		d.mu.Unlock()
	}
	return err
}

// ReactionsForMessages batch-loads emoji tallies for a set of message IDs in a single chat.
func (d *DB) ReactionsForMessages(ctx context.Context, chatJID string, msgIDs []string) map[string][]ReactionTally {
	if len(msgIDs) == 0 {
		return nil
	}
	resolved := d.ResolveLID(chatJID)
	d.mu.RLock()
	hasRx := d.chatsWithReactions[resolved]
	d.mu.RUnlock()
	if !hasRx {
		return nil
	}
	seen := make(map[string]bool, len(msgIDs))
	ph := make([]string, 0, minInt(len(msgIDs), 200))
	args := make([]any, 0, minInt(len(msgIDs), 200)+1)
	args = append(args, resolved)
	for _, id := range msgIDs {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ph = append(ph, "?")
		args = append(args, id)
		if len(ph) == 200 {
			break
		}
	}
	if len(ph) == 0 {
		return nil
	}
	rows, err := d.r.QueryContext(ctx, `
		SELECT target_msg_id, sender_jid, sender_name, emoji
		FROM reactions
		WHERE chat_jid = ? AND target_msg_id IN (`+strings.Join(ph, ",")+`) AND emoji != ''
		ORDER BY timestamp ASC, sender_jid ASC
	`, args...)
	if err != nil {
		return nil
	}
	defer rows.Close()

	type emojiAcc struct {
		order   []string
		senders map[string][]string
	}
	byMsg := make(map[string]*emojiAcc)
	for rows.Next() {
		var msgID, senderJID, senderName, emoji string
		if rows.Scan(&msgID, &senderJID, &senderName, &emoji) != nil || emoji == "" {
			continue
		}
		if senderJID != "" && d.IsExplicitlyBlocked(senderJID) {
			continue
		}
		acc := byMsg[msgID]
		if acc == nil {
			acc = &emojiAcc{senders: make(map[string][]string)}
			byMsg[msgID] = acc
		}
		if _, exists := acc.senders[emoji]; !exists {
			acc.order = append(acc.order, emoji)
		}
		acc.senders[emoji] = append(acc.senders[emoji], d.resolveVoterName(senderJID, senderName))
	}
	if len(byMsg) == 0 {
		return nil
	}
	out := make(map[string][]ReactionTally, len(byMsg))
	for msgID, acc := range byMsg {
		tallies := make([]ReactionTally, 0, len(acc.order))
		for _, em := range acc.order {
			s := acc.senders[em]
			tallies = append(tallies, ReactionTally{Emoji: em, Count: len(s), Senders: s})
		}
		out[msgID] = tallies
	}
	return out
}

func (d *DB) UpsertLabel(ctx context.Context, l Label) error {
	id := strings.TrimSpace(l.ID)
	if id == "" {
		return nil
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO labels(id, name, color, deleted, updated_at)
		VALUES(?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE labels.name END,
			color = excluded.color,
			deleted = excluded.deleted,
			updated_at = excluded.updated_at
	`, id, strings.TrimSpace(l.Name), l.Color, boolInt(l.Deleted), time.Now().Unix())
	return err
}

func (d *DB) SetLabelAssociation(ctx context.Context, labelID, chatJID, msgID string, labeled bool) error {
	labelID = strings.TrimSpace(labelID)
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	msgID = strings.TrimSpace(msgID)
	if labelID == "" || resolved == "" {
		return nil
	}
	if !labeled {
		_, err := d.w.ExecContext(ctx, `DELETE FROM label_associations WHERE label_id = ? AND chat_jid = ? AND msg_id = ?`, labelID, resolved, msgID)
		return err
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO label_associations(label_id, chat_jid, msg_id, updated_at)
		VALUES(?, ?, ?, ?)
		ON CONFLICT(label_id, chat_jid, msg_id) DO UPDATE SET updated_at = excluded.updated_at
	`, labelID, resolved, msgID, time.Now().Unix())
	return err
}

func (d *DB) ListLabels(ctx context.Context) ([]Label, error) {
	allowFilter := ""
	if d.FirewallMode() == FirewallModeAllowlist {
		allowFilter = `
		          AND (la.chat_jid IN (SELECT jid FROM allowed_chats)
		               OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = la.chat_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))`
	}
	rows, err := d.r.QueryContext(ctx, `
		SELECT l.id, l.name, l.color,
		       (SELECT COUNT(DISTINCT la.chat_jid) FROM label_associations la
		        WHERE la.label_id = l.id AND la.msg_id = ''
		          AND la.chat_jid NOT IN (SELECT jid FROM blocked_chats)
		          AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = la.chat_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))`+allowFilter+`
		       ) AS chat_cnt
		FROM labels l
		WHERE l.deleted = 0
		ORDER BY l.name ASC, l.id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Label
	for rows.Next() {
		var l Label
		if rows.Scan(&l.ID, &l.Name, &l.Color, &l.ChatCount) == nil {
			out = append(out, l)
		}
	}
	return out, rows.Err()
}

// ResolveLabelID resolves a label ID or case-insensitive label name to (id, name).
func (d *DB) ResolveLabelID(ctx context.Context, nameOrID string) (string, string, error) {
	q := strings.TrimSpace(nameOrID)
	if q == "" {
		return "", "", fmt.Errorf("label is required")
	}
	var id, name string
	if err := d.r.QueryRowContext(ctx, `SELECT id, name FROM labels WHERE deleted = 0 AND (id = ? OR lower(name) = lower(?)) LIMIT 1`, q, q).Scan(&id, &name); err == nil {
		return id, name, nil
	}
	return q, q, nil
}

func (d *DB) ChatJIDsForLabel(ctx context.Context, nameOrID string) (map[string]bool, error) {
	id, _, err := d.ResolveLabelID(ctx, nameOrID)
	if err != nil {
		return nil, err
	}
	rows, err := d.r.QueryContext(ctx, `SELECT DISTINCT chat_jid FROM label_associations WHERE label_id = ?`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var jid string
		if rows.Scan(&jid) == nil && jid != "" {
			out[jid] = true
		}
	}
	return out, rows.Err()
}

func (d *DB) ChatSummary(ctx context.Context, chatJID string) ChatSummary {
	resolved := d.ResolveLID(chatJID)
	var out ChatSummary
	if d.stmtChatSummary != nil {
		_ = d.stmtChatSummary.QueryRowContext(ctx, resolved).Scan(&out.MessageCount, &out.FirstTS, &out.LastTS)
	}
	d.mu.RLock()
	if ct, ok := d.contactsByJID[resolved]; ok {
		cp := ct
		out.Contact = &cp
	}
	d.mu.RUnlock()
	return out
}

func (d *DB) ListChats(ctx context.Context, f ListFilter) ([]Chat, error) {
	chats, _, err := d.ListChatsPage(ctx, f)
	return chats, err
}

func (d *DB) ListChatsPage(ctx context.Context, f ListFilter) ([]Chat, int, error) {
	d.maybeSyncFirewall()
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 30
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	nowUnix := time.Now().Unix()
	var labelJIDs map[string]bool
	if lbl := strings.TrimSpace(f.Label); lbl != "" {
		var lErr error
		labelJIDs, lErr = d.ChatJIDsForLabel(ctx, lbl)
		if lErr != nil {
			return nil, 0, lErr
		}
		if len(labelJIDs) == 0 {
			return []Chat{}, 0, nil
		}
	}
	if !f.IncludeBlocked {
		qLower := foldAccents(strings.TrimSpace(f.Query))
		d.mu.RLock()
		out := make([]Chat, 0, minInt(f.Limit, len(d.dirIndex)))
		total := 0
		for i := range d.dirIndex {
			e := &d.dirIndex[i]
			if !e.hasChat {
				continue
			}
			c := e.chat
			if labelJIDs != nil && !labelJIDs[c.JID] {
				continue
			}
			if f.OnlyGroups && !c.IsGroup {
				continue
			}
			if f.OnlyDirect && c.IsGroup {
				continue
			}
			if f.OnlyUnread && c.UnreadCount <= 0 {
				continue
			}
			if f.OnlyMuted && !(c.MutedUntil < 0 || c.MutedUntil > nowUnix) {
				continue
			}
			if f.OnlyPinned && !c.Pinned {
				continue
			}
			if f.OnlyBusiness && !c.IsBusiness {
				continue
			}
			if f.Archived != nil && c.Archived != *f.Archived {
				continue
			}
			if f.OnlyUnreplied && (c.LastMessageFromMe || c.LastMessageAt <= 0 || c.Archived) {
				continue
			}
			if f.OnlyNonEmpty && labelJIDs == nil && !f.OnlyUnread && !f.OnlyMuted && !f.OnlyPinned && !f.OnlyBusiness && f.Archived == nil && c.LastMessageAt <= 0 {
				continue
			}
			if f.AfterTS > 0 {
				// dirIndex is sorted by LastMessageAt DESC, so we can stop immediately.
				if c.LastMessageAt < f.AfterTS {
					break
				}
			}
			if qLower != "" {
				matched := strings.Contains(e.jidLower, qLower) || strings.Contains(e.digits, qLower)
				if !matched {
					for _, nl := range e.namesLower {
						if strings.Contains(nl, qLower) {
							matched = true
							break
						}
					}
				}
				if !matched {
					continue
				}
			}
			total++
			if total <= f.Offset {
				continue
			}
			if len(out) < f.Limit {
				out = append(out, c)
			}
		}
		d.mu.RUnlock()
		return out, total, nil
	}

	var conds []string
	var args []any
	if len(labelJIDs) > 0 {
		ph := make([]string, 0, len(labelJIDs))
		for jid := range labelJIDs {
			ph = append(ph, "?")
			args = append(args, jid)
		}
		conds = append(conds, "jid IN ("+strings.Join(ph, ",")+")")
	}
	if f.OnlyGroups {
		conds = append(conds, "is_group = 1")
	}
	if f.OnlyDirect {
		conds = append(conds, "is_group = 0")
	}
	if f.OnlyUnread {
		conds = append(conds, "unread_count > 0")
	}
	if f.OnlyMuted {
		conds = append(conds, "(muted_until < 0 OR muted_until > ?)")
		args = append(args, nowUnix)
	}
	if f.OnlyPinned {
		conds = append(conds, "pinned = 1")
	}
	if f.OnlyBusiness {
		conds = append(conds, "is_business = 1")
	}
	if f.Archived != nil {
		conds = append(conds, "archived = ?")
		args = append(args, boolInt(*f.Archived))
	}
	if f.OnlyUnreplied {
		conds = append(conds, "last_message_from_me = 0 AND last_message_at > 0 AND archived = 0")
	} else if f.OnlyNonEmpty && !f.OnlyUnread && !f.OnlyMuted && !f.OnlyPinned && !f.OnlyBusiness && f.Archived == nil {
		conds = append(conds, "last_message_at > 0")
	}
	if f.AfterTS > 0 {
		conds = append(conds, "last_message_at >= ?")
		args = append(args, f.AfterTS)
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		like := "%" + q + "%"
		conds = append(conds, "(name LIKE ? OR phone LIKE ? OR jid LIKE ?)")
		args = append(args, like, like, like)
	}

	whereSQL := ""
	if len(conds) > 0 {
		whereSQL = " WHERE " + strings.Join(conds, " AND ")
	}
	var total int
	_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM chats`+whereSQL, args...).Scan(&total)

	ephExpr := "ephemeral_expiration"
	if !d.hasEphemeralCol {
		ephExpr = "0"
	}
	query := `SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ` + ephExpr + ` FROM chats` + whereSQL + " ORDER BY last_message_at DESC LIMIT ? OFFSET ?"
	args = append(args, f.Limit, f.Offset)

	rows, err := d.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []Chat
	for rows.Next() {
		var c Chat
		var isGroup, isBiz, archived, pinned, blocked, fromMe int
		var eph int64
		if err := rows.Scan(&c.JID, &c.Name, &c.Phone, &c.LID, &isGroup, &isBiz, &c.UnreadCount, &archived, &pinned, &c.MutedUntil, &blocked, &c.LastMessageAt, &c.LastMessageText, &fromMe, &eph); err != nil {
			return nil, 0, err
		}
		c.IsGroup, c.IsBusiness, c.Archived, c.Pinned, c.Blocked, c.LastMessageFromMe = isGroup != 0, isBiz != 0, archived != 0, pinned != 0, blocked != 0, fromMe != 0
		if eph > 0 {
			c.EphemeralExpiration = uint32(eph)
		}
		out = append(out, c)
	}
	return out, total, rows.Err()
}

func (d *DB) BlockedChats(ctx context.Context) ([]Chat, error) {
	rows, err := d.r.QueryContext(ctx, `
		SELECT b.jid,
		       COALESCE(c.name, ''),
		       COALESCE(c.phone, ''),
		       COALESCE(c.lid, ''),
		       COALESCE(c.is_group, 0),
		       COALESCE(c.unread_count, 0),
		       COALESCE(c.archived, 0),
		       1,
		       COALESCE(c.last_message_at, 0),
		       COALESCE(c.last_message_preview, ''),
		       COALESCE(c.last_message_from_me, 0)
		FROM blocked_chats b
		LEFT JOIN chats c ON c.jid = b.jid
		ORDER BY b.blocked_at DESC LIMIT 200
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
		if c.Phone == "" {
			c.Phone = phoneFromJID(c.JID)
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
	d.maybeSyncFirewall()
	resolved := d.ResolveLID(chatJID)
	isGroup := strings.HasSuffix(resolved, "@g.us")
	d.mu.RLock()
	hasBlocked := len(d.blocked) > 0
	d.mu.RUnlock()
	filterGroupSenders := isGroup && hasBlocked

	var rev []Message
	var err error
	switch {
	case !filterGroupSenders && afterTS <= 0 && beforeTS <= 0 && d.stmtReadThread != nil:
		rev, err = d.scanStmtMessages(ctx, d.stmtReadThread, resolved, limit)
	case !filterGroupSenders && afterTS > 0 && beforeTS <= 0 && d.stmtReadThreadAfter != nil:
		rev, err = d.scanStmtMessages(ctx, d.stmtReadThreadAfter, resolved, afterTS, limit)
	default:
		args := []any{resolved}
		query := `
			SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp,
			       msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id, reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept
			FROM messages
			WHERE chat_jid = ?
		`
		if filterGroupSenders {
			query += ` AND (from_me = 1 OR (sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))`
		}
		if afterTS > 0 {
			query += " AND timestamp >= ?"
			args = append(args, afterTS)
		}
		if beforeTS > 0 {
			query += " AND timestamp < ?"
			args = append(args, beforeTS)
		}
		query += " ORDER BY timestamp DESC, id DESC LIMIT ?"
		args = append(args, limit)
		rev, err = d.scanMessagesNoJoin(ctx, query, args...)
	}
	if err != nil {
		return nil, err
	}
	if isGroup && len(rev) > 0 {
		filtered := rev[:0]
		for _, m := range rev {
			if !m.FromMe && m.SenderJID != "" && d.IsExplicitlyBlocked(m.SenderJID) {
				continue
			}
			filtered = append(filtered, m)
		}
		rev = filtered
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

// ReplyPreviewEntry holds the resolved author and short redacted preview of a quoted message.
type ReplyPreviewEntry struct {
	Sender string
	Text   string
}

// ReplyContexts batch-fetches resolved sender names and short redacted previews for quoted reply IDs.
func (d *DB) ReplyContexts(ctx context.Context, chatJID string, ids []string) map[string]ReplyPreviewEntry {
	if len(ids) == 0 {
		return nil
	}
	resolved := d.ResolveLID(chatJID)
	seen := make(map[string]bool, len(ids))
	placeholders := make([]string, 0, minInt(len(ids), 200))
	args := make([]any, 0, minInt(len(ids), 200)+1)
	args = append(args, resolved)
	for _, id := range ids {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		placeholders = append(placeholders, "?")
		args = append(args, id)
		if len(placeholders) == 200 {
			break
		}
	}
	if len(placeholders) == 0 {
		return nil
	}
	rows, err := d.r.QueryContext(ctx, fmt.Sprintf(`
		SELECT id, sender_jid, sender_name, from_me, msg_type, body, media_caption, media_filename, transcript
		FROM messages
		WHERE chat_jid = ? AND id IN (%s)
	`, strings.Join(placeholders, ",")), args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := make(map[string]ReplyPreviewEntry, len(ids))
	for rows.Next() {
		var m Message
		var fromMe int
		if err := rows.Scan(&m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.MsgType, &m.Body, &m.MediaCaption, &m.MediaFilename, &m.Transcript); err == nil {
			m.ChatJID = resolved
			m.FromMe = fromMe != 0
			if !m.FromMe && m.SenderJID != "" && d.IsExplicitlyBlocked(m.SenderJID) {
				continue
			}
			d.resolveMessageDisplay(&m)
			redactMessage(&m)
			prev := messagePreview(m)
			r := []rune(prev)
			if len(r) > 60 {
				prev = string(r[:60]) + "..."
			}
			sender := m.SenderName
			if m.FromMe {
				sender = "Me"
			}
			out[m.ID] = ReplyPreviewEntry{Sender: sender, Text: prev}
		}
	}
	return out
}

// ReplyPreviews batch-fetches short redacted previews for quoted reply IDs in 1 primary-key query.
func (d *DB) ReplyPreviews(ctx context.Context, chatJID string, ids []string) map[string]string {
	ctxs := d.ReplyContexts(ctx, chatJID, ids)
	if len(ctxs) == 0 {
		return nil
	}
	out := make(map[string]string, len(ctxs))
	for id, entry := range ctxs {
		out[id] = entry.Text
	}
	return out
}

// GetPoll fetches a stored poll definition (question, ordered options, max choices, creator JID).
func (d *DB) GetPoll(ctx context.Context, chatJID, msgID string) (*Poll, error) {
	resolved := d.ResolveLID(chatJID)
	row := d.r.QueryRowContext(ctx, `
		SELECT chat_jid, msg_id, question, options_json, max_choices, creator_jid
		FROM polls WHERE chat_jid = ? AND msg_id = ? LIMIT 1
	`, resolved, strings.TrimSpace(msgID))
	var p Poll
	var optsJSON string
	if err := row.Scan(&p.ChatJID, &p.MsgID, &p.Question, &optsJSON, &p.MaxChoices, &p.CreatorJID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	_ = json.Unmarshal([]byte(optsJSON), &p.Options)
	return &p, nil
}

// PollTallies batch-fetches live vote tallies for a set of poll message IDs in a single chat.
func (d *DB) PollTallies(ctx context.Context, chatJID string, msgIDs []string) map[string][]PollTally {
	if len(msgIDs) == 0 {
		return nil
	}
	resolved := d.ResolveLID(chatJID)
	seen := make(map[string]bool, len(msgIDs))
	placeholders := make([]string, 0, minInt(len(msgIDs), 100))
	args := make([]any, 0, minInt(len(msgIDs), 100)+1)
	args = append(args, resolved)
	for _, id := range msgIDs {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		placeholders = append(placeholders, "?")
		args = append(args, id)
		if len(placeholders) == 100 {
			break
		}
	}
	if len(placeholders) == 0 {
		return nil
	}
	inClause := strings.Join(placeholders, ",")

	// 1. Load declared poll options in original order.
	pollOpts := make(map[string][]string, len(placeholders))
	if pRows, err := d.r.QueryContext(ctx, `SELECT msg_id, options_json FROM polls WHERE chat_jid = ? AND msg_id IN (`+inClause+`)`, args...); err == nil {
		for pRows.Next() {
			var id, raw string
			if pRows.Scan(&id, &raw) == nil {
				var opts []string
				_ = json.Unmarshal([]byte(raw), &opts)
				pollOpts[id] = opts
			}
		}
		_ = pRows.Close()
	}

	// 2. Load latest votes per voter.
	type voteEntry struct {
		voter  string
		picked []string
	}
	votesByPoll := make(map[string][]voteEntry, len(placeholders))
	if vRows, err := d.r.QueryContext(ctx, `
		SELECT poll_msg_id, voter_jid, voter_name, selected_json
		FROM poll_votes
		WHERE chat_jid = ? AND poll_msg_id IN (`+inClause+`)
		ORDER BY updated_at ASC, voter_jid ASC
	`, args...); err == nil {
		for vRows.Next() {
			var pollID, voterJID, voterName, raw string
			if vRows.Scan(&pollID, &voterJID, &voterName, &raw) == nil {
				if voterJID != "" && d.IsExplicitlyBlocked(voterJID) {
					continue
				}
				var sel []string
				_ = json.Unmarshal([]byte(raw), &sel)
				if len(sel) == 0 {
					continue
				}
				disp := d.resolveVoterName(voterJID, voterName)
				votesByPoll[pollID] = append(votesByPoll[pollID], voteEntry{voter: disp, picked: sel})
			}
		}
		_ = vRows.Close()
	}

	if len(votesByPoll) == 0 {
		return nil
	}

	out := make(map[string][]PollTally, len(votesByPoll))
	for pollID, entries := range votesByPoll {
		votersByOpt := make(map[string][]string)
		var extraOpts []string
		known := make(map[string]bool)
		for _, o := range pollOpts[pollID] {
			known[o] = true
		}
		for _, e := range entries {
			for _, opt := range e.picked {
				votersByOpt[opt] = append(votersByOpt[opt], e.voter)
				if !known[opt] {
					known[opt] = true
					extraOpts = append(extraOpts, opt)
				}
			}
		}
		ordered := append(append([]string{}, pollOpts[pollID]...), extraOpts...)
		tallies := make([]PollTally, 0, len(ordered))
		for _, opt := range ordered {
			vs := votersByOpt[opt]
			tallies = append(tallies, PollTally{Option: opt, Count: len(vs), Voters: vs})
		}
		out[pollID] = tallies
	}
	return out
}

func (d *DB) resolveVoterName(voterJID, storedName string) string {
	if storedName == "Me" {
		return "Me"
	}
	resolved := d.ResolveLID(voterJID)
	d.mu.RLock()
	defer d.mu.RUnlock()
	if ct, ok := d.contactsByJID[resolved]; ok {
		if disp := ct.DisplayName(); disp != "" && !strings.Contains(disp, "@") {
			return disp
		}
	}
	if ch, ok := d.chatsByJID[resolved]; ok && ch.Name != "" && !strings.Contains(ch.Name, "@") {
		return ch.Name
	}
	if storedName != "" && !strings.Contains(storedName, "@") {
		return storedName
	}
	if p := phoneFromJID(resolved); p != "" {
		return "+" + p
	}
	return resolved
}

// UpsertStatus stores an incoming or self-posted WhatsApp Status (Story) update.
func (d *DB) UpsertStatus(ctx context.Context, s StatusUpdate) error {
	if strings.TrimSpace(s.ID) == "" || strings.TrimSpace(s.SenderJID) == "" {
		return nil
	}
	ts := s.Timestamp
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO statuses(id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_direct_path, media_key, media_enc_sha256, media_sha256, media_file_length)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE statuses.sender_name END,
			body = CASE WHEN excluded.body != '' THEN excluded.body ELSE statuses.body END,
			media_caption = CASE WHEN excluded.media_caption != '' THEN excluded.media_caption ELSE statuses.media_caption END
	`, s.ID, d.ResolveLID(s.SenderJID), s.SenderName, boolInt(s.FromMe), ts,
		firstNonEmptyStr(s.MsgType, "text"), s.Body, s.MediaCaption, s.MediaMime,
		s.MediaDirectPath, s.MediaKey, s.MediaEncSHA256, s.MediaSHA256, int64(s.MediaFileLength))
	return err
}

// GetStatus fetches a single synced Status update including encrypted media download pointers.
func (d *DB) GetStatus(ctx context.Context, id string) (*StatusUpdate, error) {
	row := d.r.QueryRowContext(ctx, `
		SELECT id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime,
		       media_direct_path, media_key, media_enc_sha256, media_sha256, media_file_length
		FROM statuses WHERE id = ? LIMIT 1
	`, strings.TrimSpace(id))
	var s StatusUpdate
	var fromMe int
	var fileLen int64
	if err := row.Scan(&s.ID, &s.SenderJID, &s.SenderName, &fromMe, &s.Timestamp, &s.MsgType, &s.Body,
		&s.MediaCaption, &s.MediaMime, &s.MediaDirectPath, &s.MediaKey, &s.MediaEncSHA256, &s.MediaSHA256, &fileLen); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	s.FromMe = fromMe != 0
	if fileLen > 0 {
		s.MediaFileLength = uint64(fileLen)
	}
	if s.FromMe {
		if d.IsBlocked("status@broadcast") {
			return nil, nil
		}
	} else if d.IsBlocked(s.SenderJID) {
		return nil, nil
	}
	return &s, nil
}

// DeleteStatusLocal removes a Status update from the local SQLite store.
func (d *DB) DeleteStatusLocal(ctx context.Context, id string) error {
	_, err := d.w.ExecContext(ctx, `DELETE FROM statuses WHERE id = ?`, strings.TrimSpace(id))
	return err
}

// ListOwnStatuses returns your own posted WhatsApp Status updates since afterTS (newest first).
func (d *DB) ListOwnStatuses(ctx context.Context, afterTS int64, limit int) ([]StatusUpdate, error) {
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	if d.IsBlocked("status@broadcast") {
		return []StatusUpdate{}, nil
	}
	rows, err := d.r.QueryContext(ctx, `
		SELECT id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime
		FROM statuses
		WHERE from_me = 1 AND timestamp >= ?
		ORDER BY timestamp DESC LIMIT ?
	`, afterTS, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StatusUpdate
	for rows.Next() {
		var s StatusUpdate
		var fromMe int
		if rows.Scan(&s.ID, &s.SenderJID, &s.SenderName, &fromMe, &s.Timestamp, &s.MsgType, &s.Body, &s.MediaCaption, &s.MediaMime) != nil {
			continue
		}
		s.FromMe = fromMe != 0
		s.SenderName = "Me"
		s.Body = RedactOTP(s.Body)
		s.MediaCaption = RedactOTP(s.MediaCaption)
		out = append(out, s)
	}
	return out, rows.Err()
}

// ListStatuses returns recent WhatsApp Status updates (respecting privacy firewall and OTP redaction).
func (d *DB) ListStatuses(ctx context.Context, senderJID string, afterTS int64, limit int) ([]StatusUpdate, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	isAllowlist := d.FirewallMode() == FirewallModeAllowlist
	statusBroadcastBlocked := d.IsBlocked("status@broadcast")

	var rows *sql.Rows
	var err error
	if senderJID = strings.TrimSpace(senderJID); senderJID != "" {
		resolved := d.ResolveLID(senderJID)
		if d.IsBlocked(resolved) {
			return []StatusUpdate{}, nil
		}
		fromMeFilter := ""
		if statusBroadcastBlocked {
			fromMeFilter = " AND from_me = 0"
		}
		rows, err = d.r.QueryContext(ctx, `
			SELECT id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime
			FROM statuses
			WHERE sender_jid = ? AND timestamp >= ?`+fromMeFilter+`
			ORDER BY timestamp DESC LIMIT ?
		`, resolved, afterTS, limit)
	} else {
		peerCond := `sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = statuses.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))`
		if isAllowlist {
			peerCond += ` AND (sender_jid IN (SELECT jid FROM allowed_chats) OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = statuses.sender_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))`
		}
		var visCond string
		if statusBroadcastBlocked {
			visCond = `from_me = 0 AND ` + peerCond
		} else {
			visCond = `(from_me = 1 OR (` + peerCond + `))`
		}
		rows, err = d.r.QueryContext(ctx, `
			SELECT id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime
			FROM statuses
			WHERE timestamp >= ? AND `+visCond+`
			ORDER BY timestamp DESC LIMIT ?
		`, afterTS, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]StatusUpdate, 0, limit)
	for rows.Next() {
		var s StatusUpdate
		var fromMe int
		if err := rows.Scan(&s.ID, &s.SenderJID, &s.SenderName, &fromMe, &s.Timestamp, &s.MsgType, &s.Body, &s.MediaCaption, &s.MediaMime); err != nil {
			continue
		}
		s.FromMe = fromMe != 0
		if s.FromMe {
			if statusBroadcastBlocked {
				continue
			}
		} else if d.IsBlocked(s.SenderJID) {
			continue
		}
		if s.FromMe {
			s.SenderName = "Me"
		} else {
			s.SenderName = d.resolveVoterName(s.SenderJID, s.SenderName)
		}
		s.Body = RedactOTP(s.Body)
		s.MediaCaption = RedactOTP(s.MediaCaption)
		out = append(out, s)
		if len(out) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	return out, nil
}

// ParseFutureTime parses relative ("30m", "2h", "1d", "1w", "in 15m"), short clock ("18:30", "tomorrow 09:00"),
// local datetime ("2026-12-05 18:30"), RFC3339, or unix seconds into a future Unix timestamp.
func ParseFutureTime(spec string, now time.Time) (int64, error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return 0, fmt.Errorf("send_at is required")
	}
	low := strings.ToLower(s)
	low = strings.TrimPrefix(low, "in ")
	low = strings.TrimSpace(low)

	if strings.HasSuffix(low, "w") {
		if n, err := strconv.Atoi(strings.TrimSuffix(low, "w")); err == nil && n > 0 {
			return now.Add(time.Duration(n) * 7 * 24 * time.Hour).Unix(), nil
		}
	}
	if strings.HasSuffix(low, "d") {
		if n, err := strconv.Atoi(strings.TrimSuffix(low, "d")); err == nil && n > 0 {
			return now.Add(time.Duration(n) * 24 * time.Hour).Unix(), nil
		}
	}
	if d, err := time.ParseDuration(low); err == nil && d > 0 {
		return now.Add(d).Unix(), nil
	}
	if strings.HasPrefix(low, "tomorrow ") {
		clock := strings.TrimSpace(strings.TrimPrefix(low, "tomorrow "))
		if t, err := time.Parse("15:04", clock); err == nil {
			tmr := now.AddDate(0, 0, 1)
			target := time.Date(tmr.Year(), tmr.Month(), tmr.Day(), t.Hour(), t.Minute(), 0, 0, now.Location())
			return target.Unix(), nil
		}
	}
	if t, err := time.Parse("15:04", low); err == nil {
		target := time.Date(now.Year(), now.Month(), now.Day(), t.Hour(), t.Minute(), 0, 0, now.Location())
		if !target.After(now) {
			target = target.AddDate(0, 0, 1)
		}
		return target.Unix(), nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 1_000_000_000 {
		if n <= now.Unix() {
			return 0, fmt.Errorf("send_at %q must be in the future", spec)
		}
		return n, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04"} {
		var parsed time.Time
		var err error
		if layout == time.RFC3339 {
			parsed, err = time.Parse(layout, s)
		} else {
			parsed, err = time.ParseInLocation(layout, s, now.Location())
		}
		if err == nil {
			if !parsed.After(now) {
				return 0, fmt.Errorf("send_at %q must be in the future", spec)
			}
			return parsed.Unix(), nil
		}
	}
	return 0, fmt.Errorf("invalid send_at %q (use e.g. '30m', '2h', '18:30', 'tomorrow 09:00', '2026-12-06 09:00', or RFC3339)", spec)
}

func (d *DB) CreateScheduledMessage(ctx context.Context, sm ScheduledMessage) error {
	now := time.Now().Unix()
	if sm.CreatedAt <= 0 {
		sm.CreatedAt = now
	}
	if sm.UpdatedAt <= 0 {
		sm.UpdatedAt = now
	}
	if sm.Status == "" {
		sm.Status = "pending"
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO scheduled_messages(id, chat_jid, chat_name, body, file_path, caption, media_type, reply_to_id, send_at, status, sent_msg_id, error_text, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, sm.ID, d.ResolveLID(sm.ChatJID), sm.ChatName, sm.Body, sm.FilePath, sm.Caption, sm.MediaType, sm.ReplyToID,
		sm.SendAt, sm.Status, sm.SentMsgID, sm.ErrorText, sm.CreatedAt, sm.UpdatedAt)
	return err
}

func (d *DB) ListScheduledMessages(ctx context.Context, status string, limit int) ([]ScheduledMessage, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	var rows *sql.Rows
	var err error
	if st := strings.TrimSpace(status); st != "" && st != "all" {
		rows, err = d.r.QueryContext(ctx, `
			SELECT id, chat_jid, chat_name, body, file_path, caption, media_type, reply_to_id, send_at, status, sent_msg_id, error_text, created_at, updated_at
			FROM scheduled_messages WHERE status = ? ORDER BY send_at ASC LIMIT ?
		`, st, limit)
	} else {
		rows, err = d.r.QueryContext(ctx, `
			SELECT id, chat_jid, chat_name, body, file_path, caption, media_type, reply_to_id, send_at, status, sent_msg_id, error_text, created_at, updated_at
			FROM scheduled_messages ORDER BY CASE WHEN status='pending' THEN 0 ELSE 1 END, send_at ASC LIMIT ?
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ScheduledMessage
	for rows.Next() {
		var sm ScheduledMessage
		if rows.Scan(&sm.ID, &sm.ChatJID, &sm.ChatName, &sm.Body, &sm.FilePath, &sm.Caption, &sm.MediaType, &sm.ReplyToID,
			&sm.SendAt, &sm.Status, &sm.SentMsgID, &sm.ErrorText, &sm.CreatedAt, &sm.UpdatedAt) == nil {
			out = append(out, sm)
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	return out, nil
}

func (d *DB) DueScheduledMessages(ctx context.Context, nowTS int64) ([]ScheduledMessage, error) {
	rows, err := d.r.QueryContext(ctx, `
		SELECT id, chat_jid, chat_name, body, file_path, caption, media_type, reply_to_id, send_at, status, sent_msg_id, error_text, created_at, updated_at
		FROM scheduled_messages
		WHERE status = 'pending' AND send_at <= ?
		ORDER BY send_at ASC LIMIT 10
	`, nowTS)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ScheduledMessage
	for rows.Next() {
		var sm ScheduledMessage
		if rows.Scan(&sm.ID, &sm.ChatJID, &sm.ChatName, &sm.Body, &sm.FilePath, &sm.Caption, &sm.MediaType, &sm.ReplyToID,
			&sm.SendAt, &sm.Status, &sm.SentMsgID, &sm.ErrorText, &sm.CreatedAt, &sm.UpdatedAt) == nil {
			out = append(out, sm)
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	return out, nil
}

func (d *DB) UpdateScheduledMessageStatus(ctx context.Context, id, status, sentMsgID, errText string) error {
	_, err := d.w.ExecContext(ctx, `
		UPDATE scheduled_messages SET status = ?, sent_msg_id = ?, error_text = ?, updated_at = ?
		WHERE id = ?
	`, status, sentMsgID, errText, time.Now().Unix(), strings.TrimSpace(id))
	return err
}

func (d *DB) CancelScheduledMessage(ctx context.Context, id string) (bool, error) {
	res, err := d.w.ExecContext(ctx, `
		UPDATE scheduled_messages SET status = 'cancelled', updated_at = ?
		WHERE id = ? AND status = 'pending'
	`, time.Now().Unix(), strings.TrimSpace(id))
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// Brief aggregates WhatsApp stats, unreplied direct chats, active groups, and recent media
// using pre-prepared zero-join indexed queries + in-memory chat name/firewall caches.
func (d *DB) Brief(ctx context.Context, hours int, onlyDirect bool, msgsPerChat, limit int) (BriefData, error) {
	if hours <= 0 || hours > 168 {
		hours = 24
	}
	if msgsPerChat < 0 {
		msgsPerChat = 0
	} else if msgsPerChat > 10 {
		msgsPerChat = 10
	}
	if limit <= 0 || limit > 50 {
		limit = 8
	}
	now := time.Now().Unix()
	since := now - int64(hours)*3600

	out := BriefData{
		Stats:           d.Stats(ctx),
		UnrepliedDirect: []BriefChatItem{},
	}

	unreplied, err := d.ListChats(ctx, ListFilter{OnlyDirect: true, OnlyUnreplied: true, AfterTS: since, Limit: limit})
	if err != nil {
		return out, err
	}
	if len(unreplied) == 0 {
		fallbackLimit := minInt(limit, 5)
		unreplied, err = d.ListChats(ctx, ListFilter{OnlyDirect: true, OnlyUnreplied: true, Limit: fallbackLimit})
		if err != nil {
			return out, err
		}
	}
	var unrepliedMsgs map[string][]Message
	if msgsPerChat > 0 && len(unreplied) > 0 {
		jids := make([]string, len(unreplied))
		for i, ch := range unreplied {
			jids[i] = ch.JID
		}
		unrepliedMsgs = d.batchRecentMessages(ctx, jids, 0, msgsPerChat)
	}
	for _, ch := range unreplied {
		ch.LastMessageText = RedactOTP(ch.LastMessageText)
		item := BriefChatItem{Chat: ch}
		if ch.LastMessageAt > 0 && now > ch.LastMessageAt {
			item.WaitingMinutes = (now - ch.LastMessageAt) / 60
		}
		if msgs := unrepliedMsgs[ch.JID]; len(msgs) > 0 {
			for i := range msgs {
				redactMessage(&msgs[i])
			}
			item.RecentMessages = msgs
		}
		out.UnrepliedDirect = append(out.UnrepliedDirect, item)
	}

	if !onlyDirect {
		groups, err := d.ListChats(ctx, ListFilter{OnlyGroups: true, AfterTS: since, Limit: limit})
		if err == nil && len(groups) > 0 {
			placeholders := make([]string, len(groups))
			cntArgs := make([]any, 0, len(groups)+1)
			groupJIDs := make([]string, len(groups))
			for i, g := range groups {
				placeholders[i] = "?"
				cntArgs = append(cntArgs, g.JID)
				groupJIDs[i] = g.JID
			}
			cntArgs = append(cntArgs, since)
			d.maybeSyncFirewall()
			d.mu.RLock()
			hasBlockedGrp := len(d.blocked) > 0
			d.mu.RUnlock()
			senderFilter := ""
			if hasBlockedGrp {
				senderFilter = ` AND (from_me = 1 OR (sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))`
			}
			counts := make(map[string]int, len(groups))
			if rows, err := d.r.QueryContext(ctx, fmt.Sprintf(
				`SELECT chat_jid, COUNT(*) FROM messages WHERE chat_jid IN (%s) AND timestamp >= ?%s GROUP BY chat_jid`,
				strings.Join(placeholders, ","), senderFilter,
			), cntArgs...); err == nil {
				for rows.Next() {
					var jid string
					var cnt int
					if rows.Scan(&jid, &cnt) == nil {
						counts[jid] = cnt
					}
				}
				_ = rows.Close()
			}
			var groupMsgs map[string][]Message
			if msgsPerChat > 0 {
				groupMsgs = d.batchRecentMessages(ctx, groupJIDs, since, msgsPerChat)
			}
			for _, g := range groups {
				g.LastMessageText = RedactOTP(g.LastMessageText)
				item := BriefChatItem{Chat: g, MessageCount: counts[g.JID]}
				if msgs := groupMsgs[g.JID]; len(msgs) > 0 {
					if hasBlockedGrp {
						g.LastMessageText = RedactOTP(messagePreview(msgs[len(msgs)-1]))
						item.Chat = g
					}
					seen := make(map[string]bool, len(msgs))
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
				out.ActiveGroups = append(out.ActiveGroups, item)
			}
		}
	}

	d.maybeSyncFirewall()
	d.mu.RLock()
	isAllowlist := d.fwMode == FirewallModeAllowlist
	hasBlocked := len(d.blocked) > 0
	d.mu.RUnlock()

	var mediaRows []Message
	if !isAllowlist && !hasBlocked && d.stmtRecentMedia != nil {
		mediaRows, err = d.scanStmtMessages(ctx, d.stmtRecentMedia, since)
	} else {
		var mConds []string
		mConds = append(mConds,
			"timestamp >= ?",
			"msg_type IN ('voice_note', 'audio', 'document', 'image', 'video')",
			"chat_jid NOT IN (SELECT jid FROM blocked_chats)",
			"NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.chat_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))",
		)
		if isAllowlist {
			mConds = append(mConds, "(chat_jid IN (SELECT jid FROM allowed_chats) OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.chat_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))")
		}
		if hasBlocked {
			mConds = append(mConds, "(from_me = 1 OR (sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))")
		}
		mediaSQL := `SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id, reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept FROM messages WHERE ` + strings.Join(mConds, " AND ") + ` ORDER BY timestamp DESC LIMIT 12`
		mediaRows, err = d.scanMessagesNoJoin(ctx, mediaSQL, since)
	}
	if err == nil && len(mediaRows) > 0 {
		for i := range mediaRows {
			if d.IsBlocked(mediaRows[i].ChatJID) || (!mediaRows[i].FromMe && mediaRows[i].SenderJID != "" && d.IsExplicitlyBlocked(mediaRows[i].SenderJID)) {
				continue
			}
			redactMessage(&mediaRows[i])
			out.RecentMedia = append(out.RecentMedia, mediaRows[i])
			if len(out.RecentMedia) == 6 {
				break
			}
		}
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
	if opt.ChatJID != "" {
		conds = append(conds, "m.chat_jid = ?")
		args = append(args, d.ResolveLID(opt.ChatJID))
	}
	if sender := strings.TrimSpace(opt.Sender); sender != "" {
		like := "%" + sender + "%"
		sLow := foldAccents(sender)
		var matchedJIDs []string
		d.mu.RLock()
		for i := range d.dirIndex {
			e := &d.dirIndex[i]
			for _, nl := range e.namesLower {
				if strings.Contains(nl, sLow) {
					matchedJIDs = append(matchedJIDs, e.chat.JID)
					break
				}
			}
			if len(matchedJIDs) >= 50 {
				break
			}
		}
		d.mu.RUnlock()
		if len(matchedJIDs) > 0 {
			ph := make([]string, len(matchedJIDs))
			for i := range matchedJIDs {
				ph[i] = "?"
			}
			conds = append(conds, fmt.Sprintf("(m.sender_name LIKE ? OR m.sender_jid LIKE ? OR m.sender_jid IN (%s))", strings.Join(ph, ",")))
			args = append(args, like, like)
			for _, jid := range matchedJIDs {
				args = append(args, jid)
			}
		} else {
			conds = append(conds, "(m.sender_name LIKE ? OR m.sender_jid LIKE ?)")
			args = append(args, like, like)
		}
	}
	if mt := strings.ToLower(strings.TrimSpace(opt.MsgType)); mt != "" {
		if mt == "link" {
			conds = append(conds, "(m.body LIKE '%http://%' OR m.body LIKE '%https://%')")
		} else {
			conds = append(conds, "m.msg_type = ?")
			args = append(args, mt)
		}
	}
	if opt.StarredOnly {
		conds = append(conds, "m.starred = 1")
	}
	if opt.FromMe != nil {
		conds = append(conds, "m.from_me = ?")
		args = append(args, boolInt(*opt.FromMe))
	}
	if opt.AfterTS > 0 {
		conds = append(conds, "m.timestamp >= ?")
		args = append(args, opt.AfterTS)
	}
	if opt.BeforeTS > 0 {
		conds = append(conds, "m.timestamp < ?")
		args = append(args, opt.BeforeTS)
	}

	d.maybeSyncFirewall()
	d.mu.RLock()
	hasBlocked := len(d.blocked) > 0
	isAllowlist := d.fwMode == FirewallModeAllowlist
	d.mu.RUnlock()
	if hasBlocked && opt.ChatJID == "" {
		conds = append(conds, "m.chat_jid NOT IN (SELECT jid FROM blocked_chats)")
		conds = append(conds, "NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = m.chat_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))")
	}
	if hasBlocked {
		conds = append(conds, "(m.from_me = 1 OR (m.sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = m.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))")
	}
	if isAllowlist && opt.ChatJID == "" {
		conds = append(conds, "(m.chat_jid IN (SELECT jid FROM allowed_chats) OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = m.chat_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))")
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = "WHERE " + strings.Join(conds, " AND ")
	}
	fetchLimit := opt.Limit
	if hasBlocked && opt.ChatJID == "" {
		fetchLimit = minInt(opt.Limit+10, 100)
	}

	sqlStr := fmt.Sprintf(`
		SELECT m.chat_jid, m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
		       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id, m.reply_sender, m.reply_preview, m.edited, m.original_body, m.starred, m.receipt_status, m.pinned_until, m.kept
		FROM messages m
		%s
		%s
		ORDER BY m.timestamp DESC LIMIT ?
	`, joinFTS, whereClause)
	argsWithLim := append(append([]any(nil), args...), fetchLimit)

	msgs, err := d.scanMessagesNoJoin(ctx, sqlStr, argsWithLim...)
	if err == nil && len(msgs) == 0 && q != "" {
		// Retry with prefix wildcard only when exact/porter match returns 0 hits.
		if pq := sanitizeFTSQueryPrefix(q); pq != args[0] {
			pArgs := append([]any{pq}, args[1:]...)
			pArgs = append(pArgs, fetchLimit)
			if pMsgs, pErr := d.scanMessagesNoJoin(ctx, sqlStr, pArgs...); pErr == nil {
				msgs = pMsgs
			}
		}
	}
	if err != nil && q != "" {
		// Accent-insensitive fallback scan when FTS5 is unavailable or rejects special characters.
		qFold := foldAccents(q)
		otherConds := conds[1:]
		otherWhere := ""
		if len(otherConds) > 0 {
			otherWhere = "WHERE " + strings.Join(otherConds, " AND ")
		}
		fallbackSQL := fmt.Sprintf(`
			SELECT m.chat_jid, m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
			       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id, m.reply_sender, m.reply_preview, m.edited, m.original_body, m.starred, m.receipt_status, m.pinned_until, m.kept
			FROM messages m
			%s ORDER BY m.timestamp DESC
		`, otherWhere)
		fbRows, fbErr := d.r.QueryContext(ctx, fallbackSQL, args[1:]...)
		if fbErr != nil {
			err = fbErr
		} else {
			err = nil
			msgs = nil
			for fbRows.Next() {
				var m Message
				var fromMe, edited, starred, kept int
				if scanErr := fbRows.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
					&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID, &m.ReplySender, &m.ReplyPreview, &edited, &m.OriginalBody, &starred, &m.ReceiptStatus, &m.PinnedUntil, &kept); scanErr != nil {
					err = scanErr
					break
				}
				if !strings.Contains(foldAccents(m.Body), qFold) &&
					!strings.Contains(foldAccents(m.MediaCaption), qFold) &&
					!strings.Contains(foldAccents(m.MediaFilename), qFold) &&
					!strings.Contains(foldAccents(m.Transcript), qFold) &&
					!strings.Contains(foldAccents(m.OriginalBody), qFold) {
					continue
				}
				m.FromMe = fromMe != 0
				m.Edited = edited != 0
				m.Starred = starred != 0
				m.Kept = kept != 0
				msgs = append(msgs, m)
				if len(msgs) >= fetchLimit {
					break
				}
			}
			if err == nil {
				err = fbRows.Err()
			}
			_ = fbRows.Close()
			if err == nil && len(msgs) > 0 {
				d.mu.RLock()
				for i := range msgs {
					d.resolveMessageDisplayLocked(&msgs[i])
				}
				d.mu.RUnlock()
			}
		}
	}
	if err == nil && q != "" {
		// Also match preserved pre-delete/pre-edit original_body (not indexed in messages_fts).
		qFold := foldAccents(q)
		origConds := append([]string{"m.original_body != ''"}, conds[1:]...)
		origSQL := fmt.Sprintf(`
			SELECT m.chat_jid, m.id, m.sender_jid, m.sender_name, m.from_me, m.timestamp,
			       m.msg_type, m.body, m.media_caption, m.media_mime, m.media_filename, m.transcript, m.reply_to_id, m.reply_sender, m.reply_preview, m.edited, m.original_body, m.starred, m.receipt_status, m.pinned_until, m.kept
			FROM messages m
			WHERE %s ORDER BY m.timestamp DESC
		`, strings.Join(origConds, " AND "))
		if oRows, oErr := d.r.QueryContext(ctx, origSQL, args[1:]...); oErr == nil {
			seenKey := make(map[string]bool, len(msgs))
			for i := range msgs {
				seenKey[msgs[i].ChatJID+"\x00"+msgs[i].ID] = true
			}
			var extra []Message
			for oRows.Next() {
				var m Message
				var fromMe, edited, starred, kept int
				if oRows.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
					&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID, &m.ReplySender, &m.ReplyPreview, &edited, &m.OriginalBody, &starred, &m.ReceiptStatus, &m.PinnedUntil, &kept) != nil {
					break
				}
				if seenKey[m.ChatJID+"\x00"+m.ID] || !strings.Contains(foldAccents(m.OriginalBody), qFold) {
					continue
				}
				m.FromMe = fromMe != 0
				m.Edited = edited != 0
				m.Starred = starred != 0
				m.Kept = kept != 0
				extra = append(extra, m)
				if len(extra) >= fetchLimit {
					break
				}
			}
			_ = oRows.Close()
			if len(extra) > 0 {
				d.mu.RLock()
				for i := range extra {
					d.resolveMessageDisplayLocked(&extra[i])
				}
				d.mu.RUnlock()
				msgs = append(msgs, extra...)
				sort.Slice(msgs, func(i, j int) bool {
					if msgs[i].Timestamp != msgs[j].Timestamp {
						return msgs[i].Timestamp > msgs[j].Timestamp
					}
					return msgs[i].ID > msgs[j].ID
				})
				if len(msgs) > fetchLimit {
					msgs = msgs[:fetchLimit]
				}
			}
		}
	}
	if err != nil {
		return nil, err
	}

	hits := make([]SearchHit, 0, minInt(len(msgs), opt.Limit))
	for i := range msgs {
		if d.IsBlocked(msgs[i].ChatJID) || (!msgs[i].FromMe && msgs[i].SenderJID != "" && d.IsExplicitlyBlocked(msgs[i].SenderJID)) {
			continue
		}
		redactMessage(&msgs[i])
		hit := SearchHit{Message: msgs[i]}
		if opt.ContextMessages > 0 && d.stmtCtxBefore != nil && d.stmtCtxAfter != nil {
			before, _ := d.scanStmtMessages(ctx, d.stmtCtxBefore, msgs[i].ChatJID, msgs[i].Timestamp, msgs[i].ID, opt.ContextMessages)
			for l, r := 0, len(before)-1; l < r; l, r = l+1, r-1 {
				before[l], before[r] = before[r], before[l]
			}
			filteredBefore := before[:0]
			for j := range before {
				if !before[j].FromMe && before[j].SenderJID != "" && d.IsExplicitlyBlocked(before[j].SenderJID) {
					continue
				}
				redactMessage(&before[j])
				filteredBefore = append(filteredBefore, before[j])
			}
			after, _ := d.scanStmtMessages(ctx, d.stmtCtxAfter, msgs[i].ChatJID, msgs[i].Timestamp, msgs[i].ID, opt.ContextMessages)
			filteredAfter := after[:0]
			for j := range after {
				if !after[j].FromMe && after[j].SenderJID != "" && d.IsExplicitlyBlocked(after[j].SenderJID) {
					continue
				}
				redactMessage(&after[j])
				filteredAfter = append(filteredAfter, after[j])
			}
			hit.ContextBefore, hit.ContextAfter = filteredBefore, filteredAfter
		}
		hits = append(hits, hit)
		if len(hits) >= opt.Limit {
			break
		}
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

	isAllowlist := d.FirewallMode() == FirewallModeAllowlist
	contactAllow := ""
	chatAllow := ""
	if isAllowlist {
		contactAllow = `
		  AND (jid IN (SELECT jid FROM allowed_chats)
		       OR (lid != '' AND lid IN (SELECT jid FROM allowed_chats))
		       OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = contacts.jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))`
		chatAllow = `
			  AND (jid IN (SELECT jid FROM allowed_chats)
			       OR (lid != '' AND lid IN (SELECT jid FROM allowed_chats))
			       OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = chats.jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))`
	}

	rows, err := d.r.QueryContext(ctx, `
		SELECT jid, phone, lid, full_name, push_name, business_name
		FROM contacts
		WHERE (full_name LIKE ? OR push_name LIKE ? OR business_name LIKE ? OR phone LIKE ? OR jid LIKE ? OR lid LIKE ?)
		  AND jid NOT IN (SELECT jid FROM blocked_chats)
		  AND (lid = '' OR lid NOT IN (SELECT jid FROM blocked_chats))
		  AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = contacts.jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))`+contactAllow+`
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
		if d.IsBlocked(c.JID) || (c.LID != "" && d.IsBlocked(c.LID)) {
			continue
		}
		seen[c.JID] = true
		out = append(out, c)
	}
	_ = rows.Close()

	if len(out) < limit {
		cRows, err := d.r.QueryContext(ctx, `
			SELECT jid, phone, lid, name FROM chats
			WHERE (name LIKE ? OR phone LIKE ? OR jid LIKE ?)
			  AND blocked = 0
			  AND jid NOT IN (SELECT jid FROM blocked_chats)
			  AND (lid = '' OR lid NOT IN (SELECT jid FROM blocked_chats))
			  AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = chats.jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))`+chatAllow+`
			ORDER BY last_message_at DESC LIMIT ?
		`, like, phoneLike, like, limit)
		if err == nil {
			for cRows.Next() {
				var jid, phone, lid, name string
				if err := cRows.Scan(&jid, &phone, &lid, &name); err == nil && !seen[jid] && !d.IsBlocked(jid) && (lid == "" || !d.IsBlocked(lid)) {
					seen[jid] = true
					out = append(out, Contact{JID: jid, Phone: phone, LID: lid, FullName: name})
					if len(out) >= limit {
						break
					}
				}
			}
			_ = cRows.Close()
		}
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

func (d *DB) scanStmtMessages(ctx context.Context, stmt *sql.Stmt, args ...any) ([]Message, error) {
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return d.scanNoJoinRows(rows)
}

func (d *DB) scanMessagesNoJoin(ctx context.Context, query string, args ...any) ([]Message, error) {
	rows, err := d.r.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return d.scanNoJoinRows(rows)
}

func (d *DB) resolveMessageDisplay(m *Message) {
	d.mu.RLock()
	d.resolveMessageDisplayLocked(m)
	d.mu.RUnlock()
}

func (d *DB) resolveMessageDisplayLocked(m *Message) {
	m.ChatName = d.chatsByJID[m.ChatJID].Name
	if m.FromMe {
		m.SenderName = "Me"
		return
	}
	if ct, ok := d.contactsByJID[m.SenderJID]; ok {
		if name := firstNonEmptyStr(ct.FullName, ct.BusinessName, ct.PushName); name != "" {
			m.SenderName = name
			return
		}
	}
	if m.ChatName != "" && !strings.HasSuffix(m.ChatJID, "@g.us") &&
		(m.SenderName == "" || m.SenderName == m.SenderJID || strings.Contains(m.SenderName, "@")) {
		m.SenderName = m.ChatName
		return
	}
	if m.SenderName == "" {
		m.SenderName = m.SenderJID
	}
}

// batchRecentMessages fetches up to perChat most-recent messages for each JID
// using the pre-prepared idx_messages_chat_ts_id B-tree seek statements (O(log N) per chat).
func (d *DB) batchRecentMessages(ctx context.Context, chatJIDs []string, afterTS int64, perChat int) map[string][]Message {
	if len(chatJIDs) == 0 || perChat <= 0 {
		return nil
	}
	d.maybeSyncFirewall()
	d.mu.RLock()
	hasBlocked := len(d.blocked) > 0
	d.mu.RUnlock()

	out := make(map[string][]Message, len(chatJIDs))
	for _, jid := range chatJIDs {
		isGroup := strings.HasSuffix(jid, "@g.us")
		var rev []Message
		var err error
		if isGroup && hasBlocked {
			args := []any{jid}
			q := `
				SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp,
				       msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id, reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept
				FROM messages
				WHERE chat_jid = ?
				  AND (from_me = 1 OR (sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))
			`
			if afterTS > 0 {
				q += " AND timestamp >= ?"
				args = append(args, afterTS)
			}
			q += " ORDER BY timestamp DESC, id DESC LIMIT ?"
			args = append(args, perChat)
			rev, err = d.scanMessagesNoJoin(ctx, q, args...)
		} else if afterTS > 0 && d.stmtReadThreadAfter != nil {
			rev, err = d.scanStmtMessages(ctx, d.stmtReadThreadAfter, jid, afterTS, perChat)
		} else if d.stmtReadThread != nil {
			rev, err = d.scanStmtMessages(ctx, d.stmtReadThread, jid, perChat)
		}
		if err != nil || len(rev) == 0 {
			continue
		}
		if isGroup {
			filtered := rev[:0]
			for _, m := range rev {
				if !m.FromMe && m.SenderJID != "" && d.IsExplicitlyBlocked(m.SenderJID) {
					continue
				}
				filtered = append(filtered, m)
			}
			rev = filtered
			if len(rev) == 0 {
				continue
			}
		}
		for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
			rev[i], rev[j] = rev[j], rev[i]
		}
		out[jid] = rev
	}
	return out
}

func (d *DB) scanNoJoinRows(rows *sql.Rows) ([]Message, error) {
	var out []Message
	for rows.Next() {
		var m Message
		var fromMe, edited, starred, kept int
		if err := rows.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
			&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID, &m.ReplySender, &m.ReplyPreview, &edited, &m.OriginalBody, &starred, &m.ReceiptStatus, &m.PinnedUntil, &kept); err != nil {
			return nil, err
		}
		m.FromMe = fromMe != 0
		m.Edited = edited != 0
		m.Starred = starred != 0
		m.Kept = kept != 0
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) > 0 {
		d.mu.RLock()
		for i := range out {
			d.resolveMessageDisplayLocked(&out[i])
		}
		d.mu.RUnlock()
	}
	return out, nil
}

func redactMessage(m *Message) {
	m.Body = RedactOTP(m.Body)
	m.MediaCaption = RedactOTP(m.MediaCaption)
	m.Transcript = RedactOTP(m.Transcript)
	if m.MediaFilename != "" {
		m.MediaFilename = RedactOTP(m.MediaFilename)
	}
	if m.ReplyPreview != "" {
		m.ReplyPreview = RedactOTP(m.ReplyPreview)
	}
	if m.OriginalBody != "" {
		m.OriginalBody = RedactOTP(m.OriginalBody)
	}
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

func truncateRunesDB(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	count := 0
	for i := range s {
		if count == max {
			return s[:i] + "..."
		}
		count++
	}
	return s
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
		text = "[" + m.MsgType + "]"
	}
	text = strings.ReplaceAll(strings.TrimSpace(text), "\n", " ")
	return truncateRunesDB(text, 140)
}

func sanitizeFTSQuery(raw string) string {
	tokens := splitWordTokens(strings.TrimSpace(raw))
	if len(tokens) == 0 {
		fields := strings.Fields(raw)
		if len(fields) == 0 {
			return `""`
		}
		tokens = fields
	}
	quoted := make([]string, 0, len(tokens))
	for _, t := range tokens {
		quoted = append(quoted, `"`+strings.ReplaceAll(t, `"`, `""`)+`"`)
	}
	return strings.Join(quoted, " ")
}

func sanitizeFTSQueryPrefix(raw string) string {
	tokens := splitWordTokens(strings.TrimSpace(raw))
	if len(tokens) == 0 {
		return sanitizeFTSQuery(raw)
	}
	quoted := make([]string, 0, len(tokens))
	for _, t := range tokens {
		clean := strings.ReplaceAll(t, `"`, `""`)
		if len(t) >= 3 {
			quoted = append(quoted, `"`+clean+`"*`)
		} else {
			quoted = append(quoted, `"`+clean+`"`)
		}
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
	otpKeywordRe   = regexp.MustCompile(`(?i)\b(otp|one[- ]time|verification|verify|passcode|login code|security code|auth(?:entication)? code|whatsapp code|confirmation code|reset code|access code|secret code|2fa|cvv|mpin|tpin|upi pin|atm pin|pin code)\b`)
	otpDigitsRe    = regexp.MustCompile(`\b(?:[A-Za-z]{1,2}-)?(?:\d{4,8}|\d{3}[- ]\d{3}|\d{2}[- ]\d{2}[- ]\d{2})\b`)
	untrustedTagRe = regexp.MustCompile(`(?i)<\s*/?\s*whatsapp_messages(?:\s[^>]*)?\s*>`)
)

// foldAccents NFD-normalizes s, strips Unicode combining marks (unicode.Mn), and lowercases,
// with a fast ASCII path so plain English strings skip normalization.
func foldAccents(s string) string {
	if s == "" {
		return ""
	}
	isASCII := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			isASCII = false
			break
		}
	}
	if isASCII {
		return strings.ToLower(s)
	}
	nfd := norm.NFD.String(s)
	var b strings.Builder
	b.Grow(len(nfd))
	for _, r := range nfd {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

func isInvisibleSmuggleRune(r rune) bool {
	return (r >= 0xE0000 && r <= 0xE007F) ||
		(r >= 0x202A && r <= 0x202E) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x200E || r == 0x200F || r == 0x061C
}

// SanitizeUntrusted strips invisible Unicode Tag/BiDi smuggling characters and escapes
// <whatsapp_messages> / </whatsapp_messages> prompt-boundary tags in untrusted WhatsApp text.
func SanitizeUntrusted(s string) string {
	if s == "" {
		return s
	}
	hasSmuggle := false
	hasLT := false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '<' {
			hasLT = true
		} else if b >= 0x80 {
			for _, r := range s[i:] {
				if isInvisibleSmuggleRune(r) {
					hasSmuggle = true
					break
				}
			}
			if !hasLT && strings.IndexByte(s[i:], '<') >= 0 {
				hasLT = true
			}
			break
		}
	}
	if !hasSmuggle && !hasLT {
		return s
	}
	out := s
	if hasSmuggle {
		var b strings.Builder
		b.Grow(len(out))
		for _, r := range out {
			if !isInvisibleSmuggleRune(r) {
				b.WriteRune(r)
			}
		}
		out = b.String()
	}
	if hasLT {
		out = untrustedTagRe.ReplaceAllString(out, "[escaped_tag]")
	}
	return out
}

// hasOTPDigitPattern is a zero-alloc ASCII fast-path for RedactOTP:
// detects >=4 contiguous digits OR hyphen/space-grouped 3+3 (123-456 / 123 456)
// or 2+2+2 (12-34-56 / 12 34 56) digit patterns so ~95% of messages skip regex.
func hasOTPDigitPattern(s string) bool {
	run := 0
	grouped := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			run++
			grouped++
			if run >= 4 || grouped >= 6 {
				return true
			}
		} else if (c == '-' || c == ' ') && run >= 2 && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' {
			run = 0
		} else {
			run = 0
			grouped = 0
		}
	}
	return false
}

// RedactOTP sanitizes untrusted text and scrubs OTPs, 2FA codes, and auth pins before returning text to an LLM.
func RedactOTP(s string) string {
	s = SanitizeUntrusted(s)
	if len(s) < 4 || !hasOTPDigitPattern(s) || !otpKeywordRe.MatchString(s) {
		return s
	}
	return otpDigitsRe.ReplaceAllString(s, "[REDACTED_OTP]")
}

// AutoReplyRule represents a local keyword or chat-scoped auto-reply trigger.
type AutoReplyRule struct {
	ID          string `json:"id"`
	Name        string `json:"name,omitempty"`
	ChatJID     string `json:"chat_jid,omitempty"`
	ChatName    string `json:"chat_name,omitempty"`
	MatchText   string `json:"match_text,omitempty"`
	ReplyBody   string `json:"reply_body"`
	DMOnly      bool   `json:"dm_only"`
	CooldownSec int    `json:"cooldown_sec"`
	Enabled     bool   `json:"enabled"`
	CreatedAt   int64  `json:"created_at"`
	UpdatedAt   int64  `json:"updated_at"`
}

func (d *DB) CreateAutoReplyRule(ctx context.Context, r AutoReplyRule) error {
	now := time.Now().Unix()
	if r.CreatedAt == 0 {
		r.CreatedAt = now
	}
	r.UpdatedAt = now
	if r.CooldownSec <= 0 {
		r.CooldownSec = 300
	}
	if r.CooldownSec < 30 {
		r.CooldownSec = 30
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO auto_reply_rules(id, name, chat_jid, chat_name, match_text, reply_body, dm_only, cooldown_sec, enabled, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, r.ID, r.Name, r.ChatJID, r.ChatName, r.MatchText, r.ReplyBody, boolInt(r.DMOnly), r.CooldownSec, boolInt(r.Enabled), r.CreatedAt, r.UpdatedAt)
	return err
}

func (d *DB) ListAutoReplyRules(ctx context.Context, onlyEnabled bool) ([]AutoReplyRule, error) {
	q := `SELECT id, name, chat_jid, chat_name, match_text, reply_body, dm_only, cooldown_sec, enabled, created_at, updated_at FROM auto_reply_rules`
	if onlyEnabled {
		q += ` WHERE enabled = 1`
	}
	q += ` ORDER BY created_at ASC`
	rows, err := d.r.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AutoReplyRule
	for rows.Next() {
		var r AutoReplyRule
		var dmOnly, enabled int
		if err := rows.Scan(&r.ID, &r.Name, &r.ChatJID, &r.ChatName, &r.MatchText, &r.ReplyBody, &dmOnly, &r.CooldownSec, &enabled, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.DMOnly = dmOnly != 0
		r.Enabled = enabled != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) SetAutoReplyEnabled(ctx context.Context, id string, enabled bool) (bool, error) {
	res, err := d.w.ExecContext(ctx, `UPDATE auto_reply_rules SET enabled = ?, updated_at = ? WHERE id = ?`, boolInt(enabled), time.Now().Unix(), strings.TrimSpace(id))
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (d *DB) DeleteAutoReplyRule(ctx context.Context, id string) (bool, error) {
	res, err := d.w.ExecContext(ctx, `DELETE FROM auto_reply_rules WHERE id = ?`, strings.TrimSpace(id))
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}
