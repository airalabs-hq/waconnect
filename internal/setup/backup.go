package setup

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/airalabs-hq/waconnect/internal/db"
)

// BackupResult summarizes a completed online backup of a waconnect profile.
type BackupResult struct {
	DataDir   string   `json:"data_dir"`
	BackupDir string   `json:"backup_dir"`
	Files     []string `json:"files"`
	TotalSize int64    `json:"total_bytes"`
}

// BackupProfile creates a consistent, owner-only (0700/0600) online snapshot of waconnect.db,
// whatsapp_session.db (using SQLite VACUUM INTO so it is safe while the daemon is live),
// and config/token files. Never stops or disturbs running daemons.
func BackupProfile(ctx context.Context, dataDir, outBaseDir string) (*BackupResult, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, fmt.Errorf("data directory is required")
	}
	if _, err := os.Stat(dataDir); err != nil {
		return nil, fmt.Errorf("data directory %q not found: %w", dataDir, err)
	}
	if strings.TrimSpace(outBaseDir) == "" {
		outBaseDir = filepath.Join(dataDir, "backups")
	}
	stamp := time.Now().Format("20060102_150405")
	destDir := filepath.Join(outBaseDir, "waconnect_backup_"+stamp)
	for i := 2; i < 100; i++ {
		if _, err := os.Stat(destDir); os.IsNotExist(err) {
			break
		}
		destDir = fmt.Sprintf("%s_%d", filepath.Join(outBaseDir, "waconnect_backup_"+stamp), i)
	}
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil, fmt.Errorf("create backup directory: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(destDir)
		}
	}()
	_ = os.Chmod(destDir, 0o700)

	res := &BackupResult{DataDir: dataDir, BackupDir: destDir}

	// Online SQLite backups via VACUUM INTO (WAL-safe while daemon is running).
	for _, dbName := range []string{"waconnect.db", "whatsapp_session.db"} {
		src := filepath.Join(dataDir, dbName)
		if !fileExists(src) {
			continue
		}
		dst := filepath.Join(destDir, dbName)
		if err := vacuumSQLiteInto(ctx, src, dst); err != nil {
			return nil, fmt.Errorf("backup %s: %w", dbName, err)
		}
		_ = os.Chmod(dst, 0o600)
		if fi, err := os.Stat(dst); err == nil {
			res.TotalSize += fi.Size()
		}
		res.Files = append(res.Files, dbName)
	}

	// Copy small JSON metadata files if present.
	for _, name := range []string{"config.json", "tokens.json"} {
		src := filepath.Join(dataDir, name)
		raw, err := os.ReadFile(src)
		if err != nil {
			continue
		}
		dst := filepath.Join(destDir, name)
		if err := atomicWriteFile(dst, raw, 0o600); err != nil {
			return nil, fmt.Errorf("backup %s: %w", name, err)
		}
		res.TotalSize += int64(len(raw))
		res.Files = append(res.Files, name)
	}

	if len(res.Files) == 0 {
		return nil, fmt.Errorf("no databases or config files found in %s", dataDir)
	}
	committed = true
	return res, nil
}

func vacuumSQLiteInto(ctx context.Context, srcPath, dstPath string) error {
	// Open without query_only (db.BackupDSN) and with busy_timeout so VACUUM INTO creates
	// a clean, compacted snapshot against a live WAL daemon without readonly-db errors.
	sqldb, err := sql.Open("sqlite", db.BackupDSN(srcPath))
	if err != nil {
		return err
	}
	defer func() { _ = sqldb.Close() }()
	sqldb.SetMaxOpenConns(1)
	_, err = sqldb.ExecContext(ctx, "VACUUM INTO ?", dstPath)
	return err
}
