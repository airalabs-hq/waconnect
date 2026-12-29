package setup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// ErrDaemonAlreadyRunning is returned when another live waconnect daemon already
// holds the exclusive per-profile lock for a data directory.
var ErrDaemonAlreadyRunning = errors.New("another waconnect daemon is already running for this profile")

// DataDirLock holds an OS-level exclusive advisory lock on <dataDir>/daemon.lock
// so two daemons can never open the same whatsapp_session.db simultaneously.
type DataDirLock struct {
	f    *os.File
	path string
}

// LockPath returns the path of the per-profile daemon lock file.
func LockPath(dataDir string) string {
	return filepath.Join(dataDir, "daemon.lock")
}

// AcquireDataDirLock acquires the exclusive OS lock on <dataDir>/daemon.lock,
// waiting up to wait for a shutting-down daemon (e.g. during an upgrade handoff)
// to finish closing WhatsApp and SQLite before returning ErrDaemonAlreadyRunning.
func AcquireDataDirLock(ctx context.Context, dataDir string, wait time.Duration) (*DataDirLock, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	deadline := time.Now().Add(wait)
	for {
		lock, acquired, err := TryLockDataDir(dataDir)
		if err != nil {
			return nil, err
		}
		if acquired {
			lock.writePID()
			return lock, nil
		}
		if wait <= 0 || !time.Now().Before(deadline) {
			return nil, fmt.Errorf("%w (%s)", ErrDaemonAlreadyRunning, dataDir)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// WaitDataDirUnlocked waits until no process holds <dataDir>/daemon.lock (meaning
// any previous daemon has fully closed WhatsApp and SQLite). Returns true once unlocked.
func WaitDataDirUnlocked(ctx context.Context, dataDir string, wait time.Duration) bool {
	if _, err := os.Stat(LockPath(dataDir)); os.IsNotExist(err) {
		return true
	}
	deadline := time.Now().Add(wait)
	for {
		lock, acquired, err := TryLockDataDir(dataDir)
		if err != nil {
			return false
		}
		if acquired {
			_ = lock.Release()
			return true
		}
		if wait <= 0 || !time.Now().Before(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (l *DataDirLock) writePID() {
	if l == nil || l.f == nil {
		return
	}
	_ = l.f.Truncate(0)
	_, _ = l.f.Seek(0, 0)
	_, _ = l.f.WriteString(strconv.Itoa(os.Getpid()) + "\n")
	_ = l.f.Sync()
}
