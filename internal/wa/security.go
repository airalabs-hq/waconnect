package wa

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SafeValidateUploadPath resolves symlinks, blocks sensitive credential paths and
// waconnect internal state files across all profiles, verifies the target is a regular
// file within maxBytes, and returns the canonical real path without loading the file
// into memory.
func SafeValidateUploadPath(filePath, dataDir string, maxBytes int64) (string, error) {
	realPath, err := resolveUploadPath(filePath, dataDir)
	if err != nil {
		return "", err
	}
	f, err := os.Open(realPath)
	if err != nil {
		return "", fmt.Errorf("open %q: %w", strings.TrimSpace(filePath), err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat %q: %w", strings.TrimSpace(filePath), err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%q is not a regular file", strings.TrimSpace(filePath))
	}
	if maxBytes > 0 && info.Size() > maxBytes {
		return "", fmt.Errorf("file exceeds %d MiB limit (%d bytes)", maxBytes>>20, info.Size())
	}
	return realPath, nil
}

func resolveUploadPath(filePath, dataDir string) (string, error) {
	fp := strings.TrimSpace(filePath)
	if fp == "" {
		return "", fmt.Errorf("file_path is required")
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
		return "", fmt.Errorf("resolve path %q: %w", fp, err)
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return "", fmt.Errorf("stat %q: %w", fp, err)
	}
	if err := checkUploadPathAllowed(realPath, dataDir); err != nil {
		return "", err
	}
	return realPath, nil
}

// SafeReadUploadFile opens a local file once (eliminating TOCTOU races), enforces a
// strict regular-file and byte-size cap via io.LimitReader, resolves symlinks, and
// blocks exfiltration of sensitive credential paths or waconnect internal state files
// (waconnect.db, whatsapp_session.db, tokens.json, daemon.json, etc.).
func SafeReadUploadFile(filePath, dataDir string, maxBytes int64) ([]byte, string, error) {
	fp := strings.TrimSpace(filePath)
	realPath, err := resolveUploadPath(fp, dataDir)
	if err != nil {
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

func isAllowedDataSubpath(rel string) bool {
	if strings.HasPrefix(rel, "downloads/") || strings.HasPrefix(rel, "exports/") || strings.HasPrefix(rel, "recordings/") {
		return true
	}
	if strings.HasPrefix(rel, "profiles/") {
		rest := strings.TrimPrefix(rel, "profiles/")
		if idx := strings.IndexByte(rest, '/'); idx > 0 {
			sub := rest[idx+1:]
			return strings.HasPrefix(sub, "downloads/") || strings.HasPrefix(sub, "exports/") || strings.HasPrefix(sub, "recordings/")
		}
	}
	return false
}

func checkUploadPathAllowed(realPath, dataDir string) error {
	clean := filepath.Clean(realPath)
	slash := strings.ToLower(filepath.ToSlash(clean))
	base := strings.ToLower(filepath.Base(clean))

	// Block waconnect internal databases, tokens, and daemon metadata in dataDir,
	// its parent root (when running under profiles/<name>), or any ~/.waconnect profile.
	if dd := strings.TrimSpace(dataDir); dd != "" {
		if ddAbs, err := filepath.Abs(dd); err == nil {
			if ddReal, err := filepath.EvalSymlinks(ddAbs); err == nil {
				ddAbs = ddReal
			}
			ddClean := filepath.Clean(ddAbs)
			roots := []string{ddClean}
			parent := filepath.Dir(ddClean)
			if strings.EqualFold(filepath.Base(parent), "profiles") {
				if root := filepath.Dir(parent); root != "" && root != parent {
					roots = append(roots, root)
				}
			}
			for _, root := range roots {
				rootSlash := strings.ToLower(filepath.ToSlash(root))
				if slash == rootSlash || strings.HasPrefix(slash, rootSlash+"/") {
					rel := strings.TrimPrefix(slash, rootSlash+"/")
					if !isAllowedDataSubpath(rel) {
						return fmt.Errorf("upload blocked: cannot read waconnect internal state file %q", filepath.Base(clean))
					}
				}
			}
		}
	}
	if strings.Contains(slash, "/.waconnect/") {
		idx := strings.Index(slash, "/.waconnect/")
		rest := slash[idx+len("/.waconnect/"):]
		if !isAllowedDataSubpath(rest) {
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
		"tokens.json": true, "daemon.json": true, "daemon.log": true, "daemon.lock": true,
		"whatsapp_session.db": true, "whatsapp_session.db-wal": true, "whatsapp_session.db-shm": true,
		"whatsmeow.db": true, "whatsmeow.db-wal": true, "whatsmeow.db-shm": true,
		"waconnect.db": true, "waconnect.db-wal": true, "waconnect.db-shm": true,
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

func (m *Manager) safeValidateUploadPath(filePath string, maxBytes int64) (string, error) {
	return SafeValidateUploadPath(filePath, m.dataDirPath(), maxBytes)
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
