package setup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/airalabs-hq/waconnect/internal/mcp"
)

const DefaultBindAddr = "127.0.0.1:18742"

type Config struct {
	DataDir      string
	BindAddr     string
	ExplicitAddr bool
}

type DaemonMeta struct {
	PID      int    `json:"pid"`
	BindAddr string `json:"bind_addr"`
	Version  string `json:"version"`
}

// NormalizeClientAddr converts wildcard bind hosts (0.0.0.0, ::, or empty host)
// into loopback equivalents (127.0.0.1 / ::1) so client HTTP calls work cross-OS.
func NormalizeClientAddr(addr string) string {
	a := strings.TrimSpace(addr)
	if a == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(a)
	if err != nil {
		return a
	}
	switch strings.TrimSpace(host) {
	case "", "0.0.0.0":
		return net.JoinHostPort("127.0.0.1", port)
	case "::":
		return net.JoinHostPort("::1", port)
	default:
		return net.JoinHostPort(host, port)
	}
}

// ClientBaseURL builds an http:// base URL with wildcard hosts normalized to loopback.
func ClientBaseURL(addr string) string {
	return "http://" + NormalizeClientAddr(addr)
}

// NormalizeClientURL converts wildcard hosts (0.0.0.0, ::) in an HTTP(S) URL to loopback.
func NormalizeClientURL(rawURL string) string {
	s := strings.TrimSpace(rawURL)
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return s
	}
	var normHost string
	switch u.Hostname() {
	case "0.0.0.0":
		normHost = "127.0.0.1"
	case "::":
		normHost = "::1"
	default:
		return s
	}
	if port := u.Port(); port != "" {
		u.Host = net.JoinHostPort(normHost, port)
	} else if strings.Contains(normHost, ":") {
		u.Host = "[" + normHost + "]"
	} else {
		u.Host = normHost
	}
	return u.String()
}

// IsLoopbackURL reports whether rawURL is an http(s) URL pointing strictly to a
// loopback host (127.0.0.1, localhost, ::1, or any loopback IP) and rejects spoofed
// hostnames such as 127.0.0.1.evil.com.
func IsLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	h := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if h == "" {
		return false
	}
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// BaseURL returns the normalized client base URL for this daemon metadata.
func (m *DaemonMeta) BaseURL() string {
	if m == nil || strings.TrimSpace(m.BindAddr) == "" {
		return ""
	}
	return ClientBaseURL(m.BindAddr)
}

// MCPURL returns the normalized client MCP URL for this daemon metadata.
func (m *DaemonMeta) MCPURL() string {
	if base := m.BaseURL(); base != "" {
		return base + "/mcp"
	}
	return ""
}

type Health struct {
	OK        bool   `json:"ok"`
	Service   string `json:"service"`
	Version   string `json:"version"`
	DataDir   string `json:"data_dir,omitempty"`
	State     string `json:"state"`
	Paired    bool   `json:"paired"`
	Connected bool   `json:"connected"`
}

type TargetResult struct {
	Agent       string         `json:"agent"`
	Transport   string         `json:"transport"`
	ServerName  string         `json:"server_name,omitempty"`
	ConfigPath  string         `json:"config_path,omitempty"`
	Applied     bool           `json:"applied"`
	ReloadHint  string         `json:"reload_hint,omitempty"`
	Error       string         `json:"error,omitempty"`
	HTTPConfig  map[string]any `json:"http_config,omitempty"`
	StdioConfig map[string]any `json:"stdio_config,omitempty"`
}

type ProfileInfo struct {
	Name      string `json:"name"`
	DataDir   string `json:"data_dir"`
	BindAddr  string `json:"bind_addr,omitempty"`
	Running   bool   `json:"running"`
	Paired    bool   `json:"paired"`
	Connected bool   `json:"connected"`
	State     string `json:"state,omitempty"`
}

var SupportedTargets = []string{
	"claude-code", "claude-desktop", "cursor", "antigravity",
	"codex", "gemini-cli", "vscode", "openclaw",
	"windsurf", "opencode", "zed", "cline", "kiro",
	"trae", "roo-code", "amp", "goose", "lmstudio",
}

func DefaultDataDir() (string, error) {
	if env := strings.TrimSpace(os.Getenv("WACONNECT_DIR")); env != "" {
		return filepath.Clean(env), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".waconnect"), nil
}

// NormalizeProfile validates and normalizes a multi-account profile slug.
// Empty or "default" returns "" (the primary ~/.waconnect directory).
func NormalizeProfile(raw string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(raw))
	if p == "" || p == "default" {
		return "", nil
	}
	if len(p) > 32 {
		return "", fmt.Errorf("profile name %q exceeds 32 characters", raw)
	}
	for _, r := range p {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return "", fmt.Errorf("invalid profile name %q (use lowercase letters, digits, '-' or '_')", raw)
		}
	}
	return p, nil
}

// ProfileDataDir resolves the isolated data directory for a profile (defaulting to ~/.waconnect
// for the default profile and ~/.waconnect/profiles/<name> for named profiles).
func ProfileDataDir(explicitDir, profile string) (dataDir string, normProfile string, err error) {
	if strings.TrimSpace(profile) == "" && strings.TrimSpace(explicitDir) == "" {
		profile = strings.TrimSpace(os.Getenv("WACONNECT_PROFILE"))
	}
	normProfile, err = NormalizeProfile(profile)
	if err != nil {
		return "", "", err
	}
	if strings.TrimSpace(explicitDir) != "" {
		return filepath.Clean(explicitDir), normProfile, nil
	}
	base, err := DefaultDataDir()
	if err != nil {
		return "", "", err
	}
	if normProfile == "" {
		return base, "", nil
	}
	return filepath.Join(base, "profiles", normProfile), normProfile, nil
}

// ProfileServerName returns the MCP server config key ("whatsapp" or "whatsapp-<profile>").
func ProfileServerName(profile string) string {
	p, err := NormalizeProfile(profile)
	if err != nil || p == "" {
		return "whatsapp"
	}
	return "whatsapp-" + p
}

// ListProfiles discovers the default profile and all named profiles under <baseDir>/profiles/.
func ListProfiles(ctx context.Context, baseDir string) ([]ProfileInfo, error) {
	if strings.TrimSpace(baseDir) == "" {
		var err error
		baseDir, err = DefaultDataDir()
		if err != nil {
			return nil, err
		}
	}
	inspect := func(name, dir string) ProfileInfo {
		pi := ProfileInfo{Name: name, DataDir: dir, State: "stopped"}
		if m, err := ReadDaemonMeta(dir); err == nil && strings.TrimSpace(m.BindAddr) != "" {
			pi.BindAddr = strings.TrimSpace(m.BindAddr)
			if h, hErr := CheckHealth(ctx, m.BaseURL()); hErr == nil && HealthMatchesDataDir(h, dir, true) {
				pi.Running = true
				pi.Paired = h.Paired
				pi.Connected = h.Connected
				pi.State = h.State
			}
		}
		return pi
	}

	var out []ProfileInfo
	if fileExists(filepath.Join(baseDir, "tokens.json")) || fileExists(filepath.Join(baseDir, "waconnect.db")) || fileExists(filepath.Join(baseDir, "daemon.json")) {
		out = append(out, inspect("default", baseDir))
	}
	profRoot := filepath.Join(baseDir, "profiles")
	if entries, err := os.ReadDir(profRoot); err == nil {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e.IsDir() {
				names = append(names, e.Name())
			}
		}
		sort.Strings(names)
		for _, name := range names {
			out = append(out, inspect(name, filepath.Join(profRoot, name)))
		}
	}
	return out, nil
}

func canonicalPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = filepath.Clean(p)
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = resolved
	}
	return filepath.Clean(p)
}

func sameDataDir(a, b string) bool {
	ca, cb := canonicalPath(a), canonicalPath(b)
	if ca == "" || cb == "" {
		return false
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}

// HealthMatchesDataDir reports whether a /healthz response belongs to dataDir.
// Daemons running v0.8.1+ include data_dir in /healthz; for legacy daemons that
// omit data_dir, trustLegacy controls whether ownership is accepted (e.g. when
// dataDir's own daemon.json pointed to that address or the caller passed --addr).
func HealthMatchesDataDir(h *Health, dataDir string, trustLegacy bool) bool {
	if h == nil || !h.OK || h.Service != "waconnect" {
		return false
	}
	if strings.TrimSpace(h.DataDir) != "" {
		return sameDataDir(h.DataDir, dataDir)
	}
	return trustLegacy
}

// PreferredBindAddr returns DefaultBindAddr for the default profile directory,
// and a stable deterministic loopback port (18743..19742) for named profiles so
// isolated accounts never collide with default or shift ports across reboots.
func PreferredBindAddr(dataDir string) string {
	defDir, err := DefaultDataDir()
	if err == nil && sameDataDir(dataDir, defDir) {
		return DefaultBindAddr
	}
	key := canonicalPath(dataDir)
	if key == "" {
		key = filepath.Clean(dataDir)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		key = strings.ToLower(key)
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	port := 18743 + int(h.Sum32()%1000)
	return fmt.Sprintf("127.0.0.1:%d", port)
}

func LoadConfig(dataDir, bindAddr string) (*Config, error) {
	if strings.TrimSpace(dataDir) == "" {
		var err error
		dataDir, err = DefaultDataDir()
		if err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	explicit := strings.TrimSpace(bindAddr) != "" || strings.TrimSpace(os.Getenv("WACONNECT_ADDR")) != ""
	if strings.TrimSpace(bindAddr) == "" {
		if env := strings.TrimSpace(os.Getenv("WACONNECT_ADDR")); env != "" {
			bindAddr = env
		} else {
			bindAddr = PreferredBindAddr(dataDir)
		}
	}
	cfg := &Config{DataDir: dataDir, BindAddr: bindAddr, ExplicitAddr: explicit}
	if !explicit {
		if m, err := ReadDaemonMeta(dataDir); err == nil && strings.TrimSpace(m.BindAddr) != "" {
			cfg.BindAddr = strings.TrimSpace(m.BindAddr)
		}
	}
	return cfg, nil
}

func (c *Config) SessionDBPath() string { return filepath.Join(c.DataDir, "whatsapp_session.db") }
func (c *Config) AppDBPath() string     { return filepath.Join(c.DataDir, "waconnect.db") }
func (c *Config) TokensPath() string    { return filepath.Join(c.DataDir, "tokens.json") }
func (c *Config) MetaPath() string      { return filepath.Join(c.DataDir, "daemon.json") }
func (c *Config) LogPath() string       { return filepath.Join(c.DataDir, "daemon.log") }
func (c *Config) BaseURL() string       { return ClientBaseURL(c.BindAddr) }
func (c *Config) MCPURL() string        { return c.BaseURL() + "/mcp" }

func LoadOrCreateTokens(dataDir string) (mcp.Tokens, error) {
	p := filepath.Join(dataDir, "tokens.json")
	if raw, err := os.ReadFile(p); err == nil {
		var t mcp.Tokens
		if json.Unmarshal(raw, &t) == nil && len(t.Full) >= 32 && len(t.ReadOnly) >= 32 {
			return t, nil
		}
	}
	t := mcp.Tokens{Full: randToken("wac"), ReadOnly: randToken("wac_ro")}
	b, _ := json.MarshalIndent(t, "", "  ")
	if err := atomicWriteFile(p, append(b, '\n'), 0o600); err != nil {
		return mcp.Tokens{}, err
	}
	return t, nil
}

func randToken(prefix string) string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

func WriteDaemonMeta(dataDir string, m DaemonMeta) error {
	b, _ := json.MarshalIndent(m, "", "  ")
	return atomicWriteFile(filepath.Join(dataDir, "daemon.json"), append(b, '\n'), 0o600)
}

var healthHTTPClient = &http.Client{Timeout: 2 * time.Second}

func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".wac-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(tmp, perm)
	backoffs := []time.Duration{15 * time.Millisecond, 30 * time.Millisecond, 50 * time.Millisecond, 80 * time.Millisecond}
	var renameErr error
	for attempt := 0; attempt < 5; attempt++ {
		renameErr = os.Rename(tmp, path)
		if renameErr == nil {
			return nil
		}
		if attempt < len(backoffs) {
			time.Sleep(backoffs[attempt])
		}
	}
	_ = os.Remove(tmp)
	return renameErr
}

func ReadDaemonMeta(dataDir string) (*DaemonMeta, error) {
	b, err := os.ReadFile(filepath.Join(dataDir, "daemon.json"))
	if err != nil {
		return nil, err
	}
	var m DaemonMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// RemoveDaemonMetaIfSelf removes daemon.json ONLY if it still belongs to myPID,
// preventing an exiting daemon from deleting a newer replacement daemon's metadata.
func RemoveDaemonMetaIfSelf(dataDir string, myPID int) {
	m, err := ReadDaemonMeta(dataDir)
	if err == nil && m.PID == myPID {
		_ = os.Remove(filepath.Join(dataDir, "daemon.json"))
	}
}

func CheckHealth(ctx context.Context, baseURL string) (*Health, error) {
	baseURL = NormalizeClientURL(baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/healthz", nil)
	if err != nil {
		return nil, err
	}
	resp, err := healthHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("healthz HTTP %d", resp.StatusCode)
	}
	var h Health
	if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
		return nil, err
	}
	if !h.OK || h.Service != "waconnect" {
		return nil, fmt.Errorf("non-waconnect service at %s", baseURL)
	}
	return &h, nil
}

// RequestShutdown asks a running local daemon to exit cleanly via authenticated POST /shutdown
// (works identically across macOS, Linux, and Windows without relying on POSIX SIGTERM).
func RequestShutdown(ctx context.Context, baseURL, fullToken string) error {
	baseURL = NormalizeClientURL(baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/shutdown", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(fullToken))
	resp, err := healthHTTPClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("shutdown HTTP %d", resp.StatusCode)
	}
	return nil
}

// StopDaemon cleanly stops an already-running daemon for dataDir (if any) and waits until
// it releases daemon.lock so an OS service or replacement daemon can start without lock contention.
func StopDaemon(ctx context.Context, dataDir string) error {
	m, err := ReadDaemonMeta(dataDir)
	if err != nil {
		return nil
	}
	stopURL := m.BaseURL()
	if stopURL != "" {
		if h, hErr := CheckHealth(ctx, stopURL); hErr == nil && !HealthMatchesDataDir(h, dataDir, true) {
			RemoveDaemonMetaIfSelf(dataDir, m.PID)
			return nil
		}
	}
	stopped := false
	if stopURL != "" {
		if toks, tErr := LoadOrCreateTokens(dataDir); tErr == nil && toks.Full != "" {
			if RequestShutdown(ctx, stopURL, toks.Full) == nil {
				stopped = true
			}
		}
	}
	if !stopped && m.PID > 0 {
		if proc, pErr := os.FindProcess(m.PID); pErr == nil {
			var sigErr error
			if runtime.GOOS == "windows" {
				sigErr = proc.Kill()
			} else {
				sigErr = proc.Signal(syscall.SIGTERM)
			}
			if sigErr != nil {
				if errors.Is(sigErr, os.ErrProcessDone) || errors.Is(sigErr, syscall.ESRCH) {
					RemoveDaemonMetaIfSelf(dataDir, m.PID)
					return nil
				}
				return fmt.Errorf("stop pid %d: %w", m.PID, sigErr)
			}
			stopped = true
		}
	}
	if !stopped {
		return nil
	}
	waitCleanExit := func(budget time.Duration) bool {
		deadline := time.Now().Add(budget)
		for time.Now().Before(deadline) {
			healthGone := true
			if stopURL != "" {
				nh, hErr := CheckHealth(ctx, stopURL)
				healthGone = hErr != nil || !HealthMatchesDataDir(nh, dataDir, true)
			}
			if healthGone && WaitDataDirUnlocked(ctx, dataDir, 0) {
				return true
			}
			time.Sleep(50 * time.Millisecond)
		}
		return false
	}
	if !waitCleanExit(12 * time.Second) {
		if m.PID > 0 {
			if proc, pErr := os.FindProcess(m.PID); pErr == nil {
				if runtime.GOOS == "windows" {
					_ = proc.Kill()
				} else {
					_ = proc.Signal(syscall.SIGTERM)
				}
			}
		}
		if !waitCleanExit(5 * time.Second) {
			return fmt.Errorf("daemon pid %d did not release %s in time", m.PID, dataDir)
		}
	}
	return nil
}

func PickAvailableLoopbackAddr(addr string) (string, error) {
	if isAddrFree(addr) {
		return addr, nil
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		host = "127.0.0.1"
	}
	base, err := strconv.Atoi(portStr)
	if err != nil || base <= 0 {
		base = 18742
	}
	for off := 1; off <= 40; off++ {
		cand := net.JoinHostPort(host, strconv.Itoa(base+off))
		if isAddrFree(cand) {
			return cand, nil
		}
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return "", err
	}
	picked := ln.Addr().String()
	_ = ln.Close()
	return picked, nil
}

func isAddrFree(addr string) bool {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

func EnsureDaemonRunning(ctx context.Context, cfg *Config, exePath string) (*Health, bool, error) {
	meta, metaErr := ReadDaemonMeta(cfg.DataDir)
	hasMeta := metaErr == nil && strings.TrimSpace(meta.BindAddr) != ""

	probeAddr := cfg.BindAddr
	trustLegacy := cfg.ExplicitAddr
	if !cfg.ExplicitAddr && hasMeta {
		probeAddr = strings.TrimSpace(meta.BindAddr)
		trustLegacy = true
	}

	if h, err := CheckHealth(ctx, ClientBaseURL(probeAddr)); err == nil {
		if HealthMatchesDataDir(h, cfg.DataDir, trustLegacy) {
			cfg.BindAddr = probeAddr
			if h.Version == "" || h.Version == mcp.Version {
				return h, false, nil
			}
			stopped := false
			if toks, tErr := LoadOrCreateTokens(cfg.DataDir); tErr == nil && toks.Full != "" {
				if RequestShutdown(ctx, cfg.BaseURL(), toks.Full) == nil {
					stopped = true
				}
			}
			sendSignalStop := func() {
				if hasMeta && meta.PID > 0 {
					if proc, pErr := os.FindProcess(meta.PID); pErr == nil {
						if runtime.GOOS == "windows" {
							_ = proc.Kill()
						} else {
							_ = proc.Signal(syscall.SIGTERM)
						}
						stopped = true
					}
				}
			}
			if !stopped {
				sendSignalStop()
			}
			if stopped {
				waitStopped := func(budget time.Duration) bool {
					stopDeadline := time.Now().Add(budget)
					for time.Now().Before(stopDeadline) {
						nh, hErr := CheckHealth(ctx, cfg.BaseURL())
						healthGone := hErr != nil || !HealthMatchesDataDir(nh, cfg.DataDir, true)
						if healthGone && WaitDataDirUnlocked(ctx, cfg.DataDir, 0) {
							return true
						}
						time.Sleep(50 * time.Millisecond)
					}
					return false
				}
				if !waitStopped(12 * time.Second) {
					sendSignalStop()
					if !waitStopped(4 * time.Second) {
						return nil, false, fmt.Errorf("previous waconnect daemon (v%s) did not release %s in time; stop it before retrying so WhatsApp pairing stays safe", h.Version, cfg.DataDir)
					}
				}
			}
		} else if cfg.ExplicitAddr {
			owner := strings.TrimSpace(h.DataDir)
			if owner == "" {
				owner = "another waconnect instance"
			}
			return nil, false, fmt.Errorf("address %s is already in use by %s", cfg.BindAddr, owner)
		}
	}

	if !cfg.ExplicitAddr {
		startAddr := cfg.BindAddr
		if !isAddrFree(startAddr) {
			pref := PreferredBindAddr(cfg.DataDir)
			if isAddrFree(pref) {
				startAddr = pref
			}
		}
		if picked, err := PickAvailableLoopbackAddr(startAddr); err == nil {
			cfg.BindAddr = picked
		}
	} else if !isAddrFree(cfg.BindAddr) {
		return nil, false, fmt.Errorf("address %s is already in use", cfg.BindAddr)
	}
	if exePath == "" {
		var err error
		if exePath, err = os.Executable(); err != nil {
			return nil, false, err
		}
	}
	logFile, err := os.OpenFile(cfg.LogPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, false, err
	}
	devNull, _ := os.Open(os.DevNull)
	cmd := exec.Command(exePath, "serve", "--dir", cfg.DataDir, "--addr", cfg.BindAddr)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = devNull, logFile, logFile
	detachProcess(cmd)
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		if devNull != nil {
			_ = devNull.Close()
		}
		return nil, false, err
	}
	_ = cmd.Process.Release()
	_ = logFile.Close()
	if devNull != nil {
		_ = devNull.Close()
	}

	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		if h, err := CheckHealth(ctx, cfg.BaseURL()); err == nil && HealthMatchesDataDir(h, cfg.DataDir, true) {
			return h, true, nil
		}
		// If a concurrent sibling stdio client won daemon.lock on a different port
		// (e.g. :18742 while we picked :18743), discover it from daemon.json immediately.
		if !cfg.ExplicitAddr {
			if m, mErr := ReadDaemonMeta(cfg.DataDir); mErr == nil && strings.TrimSpace(m.BindAddr) != "" {
				metaAddr := strings.TrimSpace(m.BindAddr)
				if metaAddr != cfg.BindAddr {
					if h, err := CheckHealth(ctx, m.BaseURL()); err == nil && HealthMatchesDataDir(h, cfg.DataDir, true) {
						cfg.BindAddr = metaAddr
						return h, false, nil
					}
				}
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	return nil, true, fmt.Errorf("daemon failed to become healthy at %s (check %s)", cfg.BaseURL(), cfg.LogPath())
}

func DetectInstalledTargets(home string) []string {
	var found []string
	seen := map[string]bool{}
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			found = append(found, name)
		}
	}
	if os.Getenv("CLAUDECODE") != "" || os.Getenv("CLAUDE_CODE_ENTRYPOINT") != "" {
		add("claude-code")
	}
	if os.Getenv("CURSOR_TRACE_ID") != "" || os.Getenv("CURSOR_AGENT") != "" {
		add("cursor")
	}
	if os.Getenv("CODEX_SANDBOX") != "" || os.Getenv("CODEX_HOME") != "" {
		add("codex")
	}
	if os.Getenv("ANTIGRAVITY_CLI") != "" || dirExists(filepath.Join(home, ".gemini", "config")) || dirExists(filepath.Join(home, ".gemini", "antigravity")) {
		add("antigravity")
	}
	if _, err := exec.LookPath("claude"); err == nil || fileExists(filepath.Join(home, ".claude.json")) {
		add("claude-code")
	}
	if dirExists(filepath.Dir(claudeDesktopConfigPath(home))) {
		add("claude-desktop")
	}
	if dirExists(filepath.Join(home, ".cursor")) {
		add("cursor")
	}
	if _, err := exec.LookPath("codex"); err == nil || dirExists(filepath.Join(home, ".codex")) {
		add("codex")
	}
	if _, err := exec.LookPath("gemini"); err == nil || fileExists(filepath.Join(home, ".gemini", "settings.json")) {
		add("gemini-cli")
	}
	if dirExists(filepath.Dir(vscodeMCPConfigPath(home))) {
		add("vscode")
	}
	if _, err := exec.LookPath("openclaw"); err == nil || dirExists(filepath.Join(home, ".openclaw")) {
		add("openclaw")
	}
	if dirExists(filepath.Join(home, ".codeium", "windsurf")) {
		add("windsurf")
	}
	if _, err := exec.LookPath("opencode"); err == nil || dirExists(filepath.Join(home, ".config", "opencode")) {
		add("opencode")
	}
	if _, err := exec.LookPath("zed"); err == nil || dirExists(filepath.Dir(zedConfigPath(home))) {
		add("zed")
	}
	if clineInstalled(home) {
		add("cline")
	}
	if _, err := exec.LookPath("kiro"); err == nil || dirExists(filepath.Join(home, ".kiro")) {
		add("kiro")
	}
	if dirExists(filepath.Dir(traeMCPConfigPath(home))) {
		add("trae")
	}
	if dirExists(filepath.Dir(filepath.Dir(rooCodeMCPConfigPath(home)))) {
		add("roo-code")
	}
	if _, err := exec.LookPath("amp"); err == nil || dirExists(filepath.Join(home, ".config", "amp")) {
		add("amp")
	}
	if _, err := exec.LookPath("goose"); err == nil || dirExists(filepath.Dir(gooseConfigPath(home))) {
		add("goose")
	}
	if dirExists(filepath.Join(home, ".lmstudio")) {
		add("lmstudio")
	}
	if len(found) == 0 {
		found = append(found, "generic")
	}
	return found
}

func ConfigureTarget(target, home, exePath, mcpURL, token string, dryRun bool) TargetResult {
	return ConfigureTargetForProfile(target, home, exePath, mcpURL, token, "", dryRun)
}

func ConfigureTargetForProfile(target, home, exePath, mcpURL, token, profile string, dryRun bool) TargetResult {
	target = normalizeTarget(target)
	normProf, _ := NormalizeProfile(profile)
	serverName := ProfileServerName(normProf)
	exePath = StableExecutablePath(exePath)

	httpSnippet := map[string]any{
		"type": "http", "url": mcpURL,
		"headers": map[string]string{"Authorization": "Bearer " + token},
	}
	stdioArgs := []string{"stdio"}
	stdioEnv := map[string]string{"WACONNECT_TOKEN": token}
	if normProf != "" {
		stdioArgs = append(stdioArgs, "--profile", normProf)
		stdioEnv["WACONNECT_PROFILE"] = normProf
	}
	// Omit hardcoded --endpoint so the stdio shim always auto-discovers the active daemon port.
	// Pass the Bearer token via env rather than CLI args so it stays out of process listings.
	stdioSnippet := map[string]any{
		"command": exePath,
		"args":    stdioArgs,
		"env":     stdioEnv,
	}
	res := TargetResult{Agent: target, ServerName: serverName, HTTPConfig: httpSnippet, StdioConfig: stdioSnippet}

	switch target {
	case "claude-code":
		res.Transport, res.ConfigPath = "http", filepath.Join(home, ".claude.json")
		res.ReloadHint = "Open a new Claude Code session (or run /mcp)."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, httpSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "claude-desktop":
		res.Transport, res.ConfigPath = "stdio", claudeDesktopConfigPath(home)
		res.ReloadHint = "Restart Claude Desktop to load " + serverName + "."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "cursor":
		res.Transport, res.ConfigPath = "http", filepath.Join(home, ".cursor", "mcp.json")
		res.ReloadHint = "Cursor auto-reloads ~/.cursor/mcp.json."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, httpSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "antigravity":
		res.Transport, res.ConfigPath = "stdio", antigravityMCPConfigPath(home)
		res.ReloadHint = "Reload MCP servers in Antigravity."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "gemini-cli":
		res.Transport, res.ConfigPath = "http", filepath.Join(home, ".gemini", "settings.json")
		res.ReloadHint = "Start a new Gemini CLI session (or run /mcp)."
		entry := map[string]any{"httpUrl": mcpURL, "headers": map[string]string{"Authorization": "Bearer " + token}}
		res.HTTPConfig = entry
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, entry); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "vscode":
		res.Transport, res.ConfigPath = "http", vscodeMCPConfigPath(home)
		res.ReloadHint = "Open VS Code Copilot Chat → MCP Servers and start " + serverName + "."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "servers", serverName, httpSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "codex":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".codex", "config.toml")
		res.ReloadHint = "Start a new Codex session."
		if !dryRun {
			if err := upsertCodexTOML(res.ConfigPath, serverName, normProf, exePath, token); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "openclaw":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".openclaw", "openclaw.json")
		res.ReloadHint = "Restart OpenClaw gateway (or reload ~/.openclaw/openclaw.json)."
		if !dryRun {
			if err := upsertNestedJSON(res.ConfigPath, []string{"mcp", "servers"}, serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "windsurf":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".codeium", "windsurf", "mcp_config.json")
		res.ReloadHint = "Refresh MCP servers in Windsurf Cascade."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "opencode":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".config", "opencode", "opencode.json")
		res.ReloadHint = "Start a new OpenCode session."
		ocCmd := append([]string{exePath}, stdioArgs...)
		entry := map[string]any{
			"type":        "local",
			"command":     ocCmd,
			"environment": stdioEnv,
			"enabled":     true,
		}
		res.StdioConfig = entry
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcp", serverName, entry); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "zed":
		res.Transport, res.ConfigPath = "stdio", zedConfigPath(home)
		res.ReloadHint = "Restart Zed or reload context servers in Assistant."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "context_servers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "cline":
		res.Transport, res.ConfigPath = "stdio", clineMCPConfigPath(home)
		res.ReloadHint = "Reload MCP Servers in Cline."
		entry := map[string]any{
			"command":  exePath,
			"args":     stdioArgs,
			"env":      stdioEnv,
			"disabled": false,
		}
		res.StdioConfig = entry
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, entry); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "kiro":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".kiro", "settings", "mcp.json")
		res.ReloadHint = "Reconnect MCP servers in Kiro."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "trae":
		res.Transport, res.ConfigPath = "stdio", traeMCPConfigPath(home)
		res.ReloadHint = "Reload MCP servers in Trae."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "roo-code":
		res.Transport, res.ConfigPath = "stdio", rooCodeMCPConfigPath(home)
		res.ReloadHint = "Reload MCP Servers in Roo Code."
		entry := map[string]any{
			"command":  exePath,
			"args":     stdioArgs,
			"env":      stdioEnv,
			"disabled": false,
		}
		res.StdioConfig = entry
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, entry); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "amp":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".config", "amp", "settings.json")
		res.ReloadHint = "Start a new Amp session."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "amp.mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "goose":
		res.Transport, res.ConfigPath = "stdio", gooseConfigPath(home)
		res.ReloadHint = "Start a new Goose session."
		if !dryRun {
			if err := upsertGooseYAML(res.ConfigPath, serverName, normProf, exePath, token); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	case "lmstudio":
		res.Transport, res.ConfigPath = "stdio", filepath.Join(home, ".lmstudio", "mcp.json")
		res.ReloadHint = "Reload MCP servers in LM Studio."
		if !dryRun {
			if err := upsertJSON(res.ConfigPath, "mcpServers", serverName, stdioSnippet); err != nil {
				res.Error = err.Error()
			} else {
				res.Applied = true
			}
		}

	default:
		res.Transport = "http"
		res.ReloadHint = "Add http_config or stdio_config to your agent's MCP config."
	}
	return res
}

func normalizeTarget(t string) string {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "claude", "claudecode", "claude_code":
		return "claude-code"
	case "claudedesktop", "claude_desktop":
		return "claude-desktop"
	case "gemini", "geminicli", "gemini_cli":
		return "gemini-cli"
	case "vs-code", "copilot":
		return "vscode"
	case "agy":
		return "antigravity"
	case "codeium":
		return "windsurf"
	case "open-code", "open_code":
		return "opencode"
	case "zed-editor":
		return "zed"
	case "claude-dev":
		return "cline"
	case "aws-kiro":
		return "kiro"
	case "trae-ide":
		return "trae"
	case "roo", "roocode", "roo_code":
		return "roo-code"
	case "ampcode", "sourcegraph-amp":
		return "amp"
	case "block-goose":
		return "goose"
	case "lm-studio", "lm_studio":
		return "lmstudio"
	case "":
		return "generic"
	default:
		return strings.ToLower(strings.TrimSpace(t))
	}
}

func antigravityMCPConfigPath(home string) string {
	v2Path := filepath.Join(home, ".gemini", "config", "mcp_config.json")
	if fileExists(v2Path) || dirExists(filepath.Join(home, ".gemini", "config")) {
		return v2Path
	}
	legacyPath := filepath.Join(home, ".gemini", "antigravity", "mcp_config.json")
	if fileExists(legacyPath) {
		return legacyPath
	}
	return v2Path
}

func claudeDesktopConfigPath(home string) string {
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Claude", "claude_desktop_config.json")
	case "windows":
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Claude", "claude_desktop_config.json")
		}
		return filepath.Join(home, "AppData", "Roaming", "Claude", "claude_desktop_config.json")
	default:
		return filepath.Join(home, ".config", "Claude", "claude_desktop_config.json")
	}
}

func vscodeUserDir(home string) string {
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Code", "User")
	case "windows":
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Code", "User")
		}
		return filepath.Join(home, "AppData", "Roaming", "Code", "User")
	default:
		return filepath.Join(home, ".config", "Code", "User")
	}
}

func vscodeMCPConfigPath(home string) string {
	return filepath.Join(vscodeUserDir(home), "mcp.json")
}

func zedConfigPath(home string) string {
	if runtime.GOOS == "windows" {
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Zed", "settings.json")
		}
		return filepath.Join(home, "AppData", "Roaming", "Zed", "settings.json")
	}
	return filepath.Join(home, ".config", "zed", "settings.json")
}

func clineInstalled(home string) bool {
	if dirExists(filepath.Join(home, ".cline", "data")) {
		return true
	}
	return dirExists(filepath.Join(vscodeUserDir(home), "globalStorage", "saoudrizwan.claude-dev"))
}

func clineMCPConfigPath(home string) string {
	vscodePath := filepath.Join(vscodeUserDir(home), "globalStorage", "saoudrizwan.claude-dev", "settings", "cline_mcp_settings.json")
	if fileExists(vscodePath) || dirExists(filepath.Dir(filepath.Dir(vscodePath))) {
		return vscodePath
	}
	return filepath.Join(home, ".cline", "data", "settings", "cline_mcp_settings.json")
}

func rooCodeMCPConfigPath(home string) string {
	return filepath.Join(vscodeUserDir(home), "globalStorage", "rooveterinaryinc.roo-cline", "settings", "mcp_settings.json")
}

func traeMCPConfigPath(home string) string {
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Trae", "User", "mcp.json")
	case "windows":
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Trae", "User", "mcp.json")
		}
		return filepath.Join(home, "AppData", "Roaming", "Trae", "User", "mcp.json")
	default:
		return filepath.Join(home, ".config", "Trae", "User", "mcp.json")
	}
}

func gooseConfigPath(home string) string {
	if runtime.GOOS == "windows" {
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Block", "goose", "config", "config.yaml")
		}
		return filepath.Join(home, "AppData", "Roaming", "Block", "goose", "config", "config.yaml")
	}
	return filepath.Join(home, ".config", "goose", "config.yaml")
}

func upsertGooseYAML(path, serverName, profile, exePath, token string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	beginMarker := "  # BEGIN waconnect"
	endMarker := "  # END waconnect"
	argsYAML := "      - stdio\n"
	extraEnv := ""
	if profile != "" {
		beginMarker = "  # BEGIN waconnect-" + profile
		endMarker = "  # END waconnect-" + profile
		argsYAML = fmt.Sprintf("      - stdio\n      - --profile\n      - %s\n", profile)
		extraEnv = fmt.Sprintf("      WACONNECT_PROFILE: %q\n", profile)
	}
	block := fmt.Sprintf(
		"%s\n  %s:\n    name: %s\n    type: stdio\n    cmd: %q\n    args:\n%s    envs:\n      WACONNECT_TOKEN: %q\n%s    enabled: true\n    timeout: 300\n%s\n",
		beginMarker, serverName, serverName, exePath, argsYAML, token, extraEnv, endMarker,
	)

	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	}
	if start, endIdx, ok := findMarkerBlock(existing, beginMarker, endMarker); ok {
		return atomicWriteFile(path, []byte(existing[:start]+block+existing[endIdx:]), 0o600)
	}
	if idx := findYAMLTopKey(existing, "extensions:"); idx != -1 {
		lineEnd := strings.IndexByte(existing[idx:], '\n')
		if lineEnd == -1 {
			return atomicWriteFile(path, []byte(existing+"\n"+block), 0o600)
		}
		insertAt := idx + lineEnd + 1
		return atomicWriteFile(path, []byte(existing[:insertAt]+block+existing[insertAt:]), 0o600)
	}
	if existing != "" && !strings.HasSuffix(existing, "\n") {
		existing += "\n"
	}
	if existing != "" {
		existing += "\n"
	}
	return atomicWriteFile(path, []byte(existing+"extensions:\n"+block), 0o600)
}

func findYAMLTopKey(doc, key string) int {
	offset := 0
	for _, line := range strings.Split(doc, "\n") {
		if strings.HasPrefix(line, key) {
			return offset
		}
		offset += len(line) + 1
	}
	return -1
}

func upsertJSON(path, rootKey, name string, entry map[string]any) error {
	return upsertNestedJSON(path, []string{rootKey}, name, entry)
}

func upsertNestedJSON(path string, keys []string, name string, entry map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		cleaned := stripJSONC(raw)
		if len(strings.TrimSpace(string(cleaned))) > 0 {
			if err := json.Unmarshal(cleaned, &doc); err != nil {
				return fmt.Errorf("invalid JSON in %s: %w", path, err)
			}
		}
	}
	cur := doc
	for _, k := range keys {
		next, _ := cur[k].(map[string]any)
		if next == nil {
			next = map[string]any{}
			cur[k] = next
		}
		cur = next
	}
	cur[name] = entry
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(path, append(out, '\n'), 0o600)
}

// stripJSONC removes // line comments, /* block comments */, and trailing commas
// outside quoted strings so VS Code / Zed JSONC settings files parse cleanly.
func stripJSONC(raw []byte) []byte {
	// Strip UTF-8 BOM if present.
	if len(raw) >= 3 && raw[0] == 0xEF && raw[1] == 0xBB && raw[2] == 0xBF {
		raw = raw[3:]
	}
	noComments := make([]byte, 0, len(raw))
	inStr := false
	esc := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inStr {
			noComments = append(noComments, c)
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		if c == '"' {
			inStr = true
			noComments = append(noComments, c)
			continue
		}
		if c == '/' && i+1 < len(raw) {
			if raw[i+1] == '/' {
				i += 2
				for i < len(raw) && raw[i] != '\n' {
					i++
				}
				if i < len(raw) {
					noComments = append(noComments, '\n')
				}
				continue
			}
			if raw[i+1] == '*' {
				i += 2
				for i+1 < len(raw) && !(raw[i] == '*' && raw[i+1] == '/') {
					i++
				}
				if i+1 < len(raw) {
					i++
				}
				continue
			}
		}
		noComments = append(noComments, c)
	}
	// Second pass: drop trailing commas immediately preceding '}' or ']' (ignoring whitespace).
	out := make([]byte, 0, len(noComments))
	inStr, esc = false, false
	for i := 0; i < len(noComments); i++ {
		c := noComments[i]
		if inStr {
			out = append(out, c)
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		if c == '"' {
			inStr = true
			out = append(out, c)
			continue
		}
		if c == ',' {
			j := i + 1
			for j < len(noComments) && (noComments[j] == ' ' || noComments[j] == '\t' || noComments[j] == '\n' || noComments[j] == '\r') {
				j++
			}
			if j < len(noComments) && (noComments[j] == '}' || noComments[j] == ']') {
				continue
			}
		}
		out = append(out, c)
	}
	return out
}

func findMarkerBlock(doc, beginMarker, endMarker string) (int, int, bool) {
	start := findExactLine(doc, beginMarker)
	if start == -1 {
		return 0, 0, false
	}
	afterBegin := start + len(beginMarker)
	relEnd := findExactLine(doc[afterBegin:], endMarker)
	if relEnd == -1 {
		return 0, 0, false
	}
	endIdx := afterBegin + relEnd + len(endMarker)
	if endIdx < len(doc) && doc[endIdx] == '\r' {
		endIdx++
	}
	if endIdx < len(doc) && doc[endIdx] == '\n' {
		endIdx++
	}
	return start, endIdx, true
}

func findExactLine(doc, line string) int {
	pos := 0
	for pos < len(doc) {
		idx := strings.Index(doc[pos:], line)
		if idx == -1 {
			return -1
		}
		abs := pos + idx
		atLineStart := abs == 0 || doc[abs-1] == '\n'
		after := abs + len(line)
		atLineEnd := after == len(doc) || doc[after] == '\n' || doc[after] == '\r'
		if atLineStart && atLineEnd {
			return abs
		}
		pos = abs + 1
	}
	return -1
}

func upsertCodexTOML(path, serverName, profile, exePath, token string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tomlKey := strings.ReplaceAll(serverName, "-", "_")
	beginMarker := "# BEGIN waconnect"
	endMarker := "# END waconnect"
	argsTOML := `["stdio"]`
	extraEnv := ""
	if profile != "" {
		beginMarker = "# BEGIN waconnect-" + profile
		endMarker = "# END waconnect-" + profile
		argsTOML = fmt.Sprintf(`["stdio", "--profile", %q]`, profile)
		extraEnv = fmt.Sprintf("WACONNECT_PROFILE = %q\n", profile)
	}
	block := fmt.Sprintf("%s\n[mcp_servers.%s]\ncommand = %q\nargs = %s\n\n[mcp_servers.%s.env]\nWACONNECT_TOKEN = %q\n%s%s\n",
		beginMarker, tomlKey, exePath, argsTOML, tomlKey, token, extraEnv, endMarker)

	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	}
	if start, endIdx, ok := findMarkerBlock(existing, beginMarker, endMarker); ok {
		return atomicWriteFile(path, []byte(existing[:start]+block+existing[endIdx:]), 0o600)
	}
	if existing != "" && !strings.HasSuffix(existing, "\n") {
		existing += "\n"
	}
	if existing != "" {
		existing += "\n"
	}
	return atomicWriteFile(path, []byte(existing+block), 0o600)
}

func fileExists(p string) bool {
	i, err := os.Stat(p)
	return err == nil && !i.IsDir()
}

func dirExists(p string) bool {
	i, err := os.Stat(p)
	return err == nil && i.IsDir()
}
