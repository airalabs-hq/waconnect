package setup_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/setup"
)

func TestBackupProfileLiveWALIntegrityPermissionsAndErrorCleanup(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	outDir := filepath.Join(t.TempDir(), "backups")

	// 1. Open a LIVE WAL app database and insert rows without closing it.
	appDBPath := filepath.Join(dataDir, "waconnect.db")
	liveDB, err := db.Open(appDBPath)
	if err != nil {
		t.Fatalf("open live app db: %v", err)
	}
	defer func() { _ = liveDB.Close() }()

	now := time.Now().Unix()
	if err := liveDB.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "911111111111@s.whatsapp.net", Phone: "911111111111", FullName: "Alice"},
		},
		Messages: []db.Message{
			{ChatJID: "911111111111@s.whatsapp.net", ID: "b1", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Alice", Timestamp: now - 60, MsgType: "text", Body: "First live WAL message"},
			{ChatJID: "911111111111@s.whatsapp.net", ID: "b2", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Alice", Timestamp: now - 30, MsgType: "text", Body: "Second live WAL message"},
		},
	}); err != nil {
		t.Fatalf("seed live app db: %v", err)
	}

	// 2. Open a LIVE WAL whatsapp_session.db with rows too.
	sessDBPath := filepath.Join(dataDir, "whatsapp_session.db")
	sessDB, err := sql.Open("sqlite", db.DSN(sessDBPath, false))
	if err != nil {
		t.Fatalf("open live session db: %v", err)
	}
	defer func() { _ = sessDB.Close() }()
	if _, err := sessDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS whatsmeow_device (jid TEXT PRIMARY KEY, token TEXT); INSERT INTO whatsmeow_device VALUES ('911111111111@s.whatsapp.net', 'tok123');`); err != nil {
		t.Fatalf("seed session db: %v", err)
	}

	// 3. Create tokens.json.
	origTokens, err := setup.LoadOrCreateTokens(dataDir)
	if err != nil {
		t.Fatalf("create tokens: %v", err)
	}

	// 4. Run BackupProfile WHILE BOTH WAL DBs ARE LIVE AND OPEN.
	res, err := setup.BackupProfile(ctx, dataDir, outDir)
	if err != nil {
		t.Fatalf("BackupProfile failed on live WAL DB: %v", err)
	}
	if len(res.Files) != 3 {
		t.Fatalf("expected 3 backed-up files (waconnect.db, whatsapp_session.db, tokens.json), got %v", res.Files)
	}

	// Verify directory & file permissions on non-Windows.
	if runtime.GOOS != "windows" {
		fi, err := os.Stat(res.BackupDir)
		if err != nil {
			t.Fatalf("stat backup dir: %v", err)
		}
		if fi.Mode().Perm() != 0o700 {
			t.Fatalf("expected 0700 on backup dir, got %04o", fi.Mode().Perm())
		}
		for _, f := range res.Files {
			p := filepath.Join(res.BackupDir, f)
			fi, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat backed-up %s: %v", f, err)
			}
			if fi.Mode().Perm() != 0o600 {
				t.Fatalf("expected 0600 on %s, got %04o", f, fi.Mode().Perm())
			}
		}
	}

	// Verify SQLite integrity_check and row count match on backed-up waconnect.db.
	verifySQLite := func(path string, query string, wantCount int) {
		t.Helper()
		sdb, err := sql.Open("sqlite", db.BackupDSN(path))
		if err != nil {
			t.Fatalf("open backup %s: %v", path, err)
		}
		defer func() { _ = sdb.Close() }()
		var integrity string
		if err := sdb.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
			t.Fatalf("integrity_check failed for %s: %q err=%v", path, integrity, err)
		}
		var cnt int
		if err := sdb.QueryRowContext(ctx, query).Scan(&cnt); err != nil || cnt != wantCount {
			t.Fatalf("row count mismatch in %s: got %d want %d (err=%v)", path, cnt, wantCount, err)
		}
	}
	verifySQLite(filepath.Join(res.BackupDir, "waconnect.db"), `SELECT COUNT(*) FROM messages`, 2)
	verifySQLite(filepath.Join(res.BackupDir, "whatsapp_session.db"), `SELECT COUNT(*) FROM whatsmeow_device`, 1)

	// Verify tokens.json content matches.
	rawTok, err := os.ReadFile(filepath.Join(res.BackupDir, "tokens.json"))
	if err != nil {
		t.Fatalf("read backed-up tokens.json: %v", err)
	}
	var gotTok struct {
		Full     string `json:"full"`
		ReadOnly string `json:"read_only"`
	}
	if err := json.Unmarshal(rawTok, &gotTok); err != nil || gotTok.Full != origTokens.Full || gotTok.ReadOnly != origTokens.ReadOnly {
		t.Fatalf("backed-up tokens mismatch: got=%+v want=%+v err=%v", gotTok, origTokens, err)
	}

	// 5. Verify partial backup dir is cleaned up on mid-way error (corrupt second DB).
	errDataDir := t.TempDir()
	errOutDir := filepath.Join(t.TempDir(), "err_backups")
	// Valid first DB so backup starts writing into destDir, then corrupt second DB causes failure.
	d1, err := db.Open(filepath.Join(errDataDir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	_ = d1.Close()
	if err := os.WriteFile(filepath.Join(errDataDir, "whatsapp_session.db"), []byte("not a valid sqlite file"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := setup.BackupProfile(ctx, errDataDir, errOutDir); err == nil {
		t.Fatal("expected BackupProfile to fail on corrupt whatsapp_session.db")
	}
	if entries, err := os.ReadDir(errOutDir); err == nil && len(entries) != 0 {
		t.Fatalf("expected failed backup to clean up partial destDir, found remaining entries: %v", entries)
	}
}
