//go:build !windows

package setup

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// TryLockDataDir attempts a non-blocking exclusive flock on <dataDir>/daemon.lock.
func TryLockDataDir(dataDir string) (*DataDirLock, bool, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, false, fmt.Errorf("create data dir: %w", err)
	}
	p := LockPath(dataDir)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, fmt.Errorf("open lock file %s: %w", p, err)
	}
	_ = os.Chmod(p, 0o600)
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("flock %s: %w", p, err)
	}
	return &DataDirLock{f: f, path: p}, true, nil
}

// Release releases the OS file lock and closes the underlying descriptor.
func (l *DataDirLock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return f.Close()
}
