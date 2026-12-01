package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	DefaultBindAddr = "127.0.0.1:18742"
	AppVersion      = "0.1.0"
)

// Config holds runtime paths and daemon settings.
type Config struct {
	DataDir      string `json:"data_dir"`
	BindAddr     string `json:"bind_addr"`
	ExplicitAddr bool   `json:"-"`
}

// DaemonMeta is written by the running daemon so CLI subcommands can find it.
type DaemonMeta struct {
	PID      int    `json:"pid"`
	BindAddr string `json:"bind_addr"`
	Version  string `json:"version"`
}

func DefaultDataDir() (string, error) {
	if env := strings.TrimSpace(os.Getenv("WACONNECT_DIR")); env != "" {
		return filepath.Clean(env), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home dir: %w", err)
	}
	return filepath.Join(home, ".waconnect"), nil
}

func DefaultAddr() string {
	if env := strings.TrimSpace(os.Getenv("WACONNECT_ADDR")); env != "" {
		return env
	}
	return DefaultBindAddr
}

func Load(dataDir, bindAddr string) (*Config, error) {
	if strings.TrimSpace(dataDir) == "" {
		var err error
		dataDir, err = DefaultDataDir()
		if err != nil {
			return nil, err
		}
	}
	explicit := strings.TrimSpace(bindAddr) != "" || strings.TrimSpace(os.Getenv("WACONNECT_ADDR")) != ""
	if strings.TrimSpace(bindAddr) == "" {
		bindAddr = DefaultAddr()
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dataDir, err)
	}
	cfg := &Config{
		DataDir:      dataDir,
		BindAddr:     bindAddr,
		ExplicitAddr: explicit,
	}
	// If no explicit address was requested, prefer the address of an already-running daemon.
	if !explicit {
		if meta, err := cfg.ReadDaemonMeta(); err == nil && strings.TrimSpace(meta.BindAddr) != "" {
			cfg.BindAddr = strings.TrimSpace(meta.BindAddr)
		}
	}
	return cfg, nil
}

func (c *Config) SessionDBPath() string { return filepath.Join(c.DataDir, "whatsapp_session.db") }
func (c *Config) AppDBPath() string     { return filepath.Join(c.DataDir, "waconnect.db") }
func (c *Config) AdminKeyPath() string  { return filepath.Join(c.DataDir, "admin.key") }
func (c *Config) MetaPath() string      { return filepath.Join(c.DataDir, "daemon.json") }
func (c *Config) LogPath() string       { return filepath.Join(c.DataDir, "daemon.log") }
func (c *Config) BaseURL() string       { return "http://" + c.BindAddr }

// LoadOrCreateAdminKey loads the 0600 local admin secret or creates a fresh 32-byte hex key.
func (c *Config) LoadOrCreateAdminKey() (string, error) {
	p := c.AdminKeyPath()
	if b, err := os.ReadFile(p); err == nil {
		key := strings.TrimSpace(string(b))
		if len(key) >= 32 {
			return key, nil
		}
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate admin key: %w", err)
	}
	key := hex.EncodeToString(buf)
	if err := os.WriteFile(p, []byte(key+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("write admin key: %w", err)
	}
	return key, nil
}

func (c *Config) WriteDaemonMeta(meta DaemonMeta) error {
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(c.MetaPath(), b, 0o600)
}

func (c *Config) ReadDaemonMeta() (*DaemonMeta, error) {
	b, err := os.ReadFile(c.MetaPath())
	if err != nil {
		return nil, err
	}
	var m DaemonMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}
