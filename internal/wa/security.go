package wa

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SafeReadUploadFile opens a local file once (eliminating TOCTOU races), enforces a
// strict regular-file and byte-size cap via io.LimitReader, resolves symlinks, and
// blocks exfiltration of sensitive credential paths or waconnect internal state files
// (waconnect.db, whatsmeow.db, tokens.json, etc.).
func SafeReadUploadFile(filePath, dataDir string, maxBytes int64) ([]byte, string, error) {
	fp := strings.TrimSpace(filePath)
	if fp == "" {
		return nil, "", fmt.Errorf("file_path is required")
	}
	if strings.HasPrefix(fp, "~/") || fp == "~" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if fp == "~" {
				fp = home
			} else {
				fp = filepath.Join(home, fp[2:])
			}
		}
	}
	absPath, err := filepath.Abs(fp)
	if err != nil {
		return nil, "", fmt.Errorf("resolve path %q: %w", fp, err)
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return nil, "", fmt.Errorf("stat %q: %w", fp, err)
	}
	if err := checkUploadPathAllowed(realPath, dataDir); err != nil {
		return nil, "", err
	}

	f, err := os.Open(realPath)
	if err != nil {
		return nil, "", fmt.Errorf("open %q: %w", fp, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, "", fmt.Errorf("stat %q: %w", fp, err)
	}
	if !info.Mode().IsRegular() {
		return nil, "", fmt.Errorf("%q is not a regular file", fp)
	}
	if maxBytes > 0 && info.Size() > maxBytes {
		return nil, "", fmt.Errorf("file exceeds %d MiB limit (%d bytes)", maxBytes>>20, info.Size())
	}

	var reader io.Reader = f
	if maxBytes > 0 {
		reader = io.LimitReader(f, maxBytes+1)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, "", fmt.Errorf("read %q: %w", fp, err)
	}
	if maxBytes > 0 && int64(len(data)) > maxBytes {
		return nil, "", fmt.Errorf("file exceeds %d MiB limit", maxBytes>>20)
	}
	return data, realPath, nil
}

func checkUploadPathAllowed(realPath, dataDir string) error {
	clean := filepath.Clean(realPath)
	slash := strings.ToLower(filepath.ToSlash(clean))
	base := strings.ToLower(filepath.Base(clean))

	// Block waconnect internal databases, tokens, and daemon metadata in dataDir or any ~/.waconnect profile.
	if dd := strings.TrimSpace(dataDir); dd != "" {
		if ddAbs, err := filepath.Abs(dd); err == nil {
			if ddReal, err := filepath.EvalSymlinks(ddAbs); err == nil {
				ddAbs = ddReal
			}
			ddSlash := strings.ToLower(filepath.ToSlash(filepath.Clean(ddAbs)))
			if slash == ddSlash || strings.HasPrefix(slash, ddSlash+"/") {
				rel := strings.TrimPrefix(slash, ddSlash+"/")
				if !strings.HasPrefix(rel, "downloads/") && !strings.HasPrefix(rel, "exports/") && !strings.HasPrefix(rel, "recordings/") {
					return fmt.Errorf("upload blocked: cannot read waconnect internal state file %q", filepath.Base(clean))
				}
			}
		}
	}
	if strings.Contains(slash, "/.waconnect/") {
		idx := strings.Index(slash, "/.waconnect/")
		rest := slash[idx+len("/.waconnect/"):]
		// Allow only downloads/, exports/, recordings/ (including under profiles/<name>/...)
		allowedSub := strings.HasPrefix(rest, "downloads/") || strings.HasPrefix(rest, "exports/") || strings.HasPrefix(rest, "recordings/") ||
			strings.Contains(rest, "/downloads/") || strings.Contains(rest, "/exports/") || strings.Contains(rest, "/recordings/")
		if !allowedSub {
			return fmt.Errorf("upload blocked: cannot read waconnect internal state file %q", filepath.Base(clean))
		}
	}

	// Block sensitive OS and developer credential directories/files.
	deniedSegments := []string{
		"/.ssh/", "/.aws/", "/.gnupg/", "/.kube/", "/.config/gcloud/", "/.config/gh/",
		"/.config/git/", "/.docker/", "/library/keychains/",
	}
	for _, seg := range deniedSegments {
		if strings.Contains(slash, seg) {
			return fmt.Errorf("upload blocked: sensitive credential directory is not uploadable")
		}
	}
	deniedPaths := []string{
		"/etc/shadow", "/etc/master.passwd", "/etc/sudoers", "/etc/gshadow",
	}
	for _, dp := range deniedPaths {
		if slash == dp {
			return fmt.Errorf("upload blocked: sensitive system file is not uploadable")
		}
	}
	deniedBases := map[string]bool{
		".netrc": true, ".npmrc": true, ".pypirc": true, ".git-credentials": true,
		"tokens.json": true, "whatsmeow.db": true, "waconnect.db": true,
		"whatsmeow.db-wal": true, "waconnect.db-wal": true,
		"whatsmeow.db-shm": true, "waconnect.db-shm": true,
	}
	if deniedBases[base] {
		return fmt.Errorf("upload blocked: sensitive credential or database file %q is not uploadable", filepath.Base(clean))
	}
	return nil
}

func (m *Manager) dataDirPath() string {
	if strings.TrimSpace(m.sessionDBPath) == "" {
		return ""
	}
	return filepath.Dir(m.sessionDBPath)
}

func (m *Manager) safeReadUploadFile(filePath string, maxBytes int64) ([]byte, string, error) {
	return SafeReadUploadFile(filePath, m.dataDirPath(), maxBytes)
}

func (m *Manager) checkNotBlocked(jids ...string) error {
	if m.db == nil {
		return nil
	}
	for _, j := range jids {
		j = strings.TrimSpace(j)
		if j != "" && m.db.IsBlocked(j) {
			return fmt.Errorf("chat %q is blocked by the privacy firewall", j)
		}
	}
	return nil
}
