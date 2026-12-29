package setup

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
)

// DoctorCheck represents one diagnostic row in `waconnect doctor`.
type DoctorCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"` // "ok", "warn", "fail"
	Detail string `json:"detail"`
	Fix    string `json:"fix,omitempty"`
}

// DoctorReport is the structured result returned by RunDoctor.
type DoctorReport struct {
	Version  string        `json:"version"`
	OS       string        `json:"os"`
	Arch     string        `json:"arch"`
	ExePath  string        `json:"exe_path"`
	Profile  string        `json:"profile"`
	DataDir  string        `json:"data_dir"`
	OK       bool          `json:"ok"`
	Warnings int           `json:"warnings"`
	Failures int           `json:"failures"`
	Checks   []DoctorCheck `json:"checks"`
}

// DoctorOptions controls RunDoctor target directories and binary lookup.
type DoctorOptions struct {
	HomeDir  string
	DataDir  string
	Profile  string
	ExePath  string
	LookPath func(string) (string, error)
}

// RunDoctor inspects the local waconnect installation, daemon health, WhatsApp pairing,
// SQLite permissions, privacy firewall, optional media tooling, AI client configs, and autostart.
func RunDoctor(ctx context.Context, opts DoctorOptions) DoctorReport {
	lookPath := opts.LookPath
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	home := opts.HomeDir
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	exe := opts.ExePath
	if exe == "" {
		exe, _ = os.Executable()
	}
	profileName := opts.Profile
	if profileName == "" {
		profileName = "default"
	}

	rep := DoctorReport{
		Version: mcp.Version,
		OS:      runtime.GOOS,
		Arch:    runtime.GOARCH,
		ExePath: exe,
		Profile: profileName,
		DataDir: opts.DataDir,
		OK:      true,
	}
	add := func(c DoctorCheck) {
		rep.Checks = append(rep.Checks, c)
		switch c.Status {
		case "warn":
			rep.Warnings++
		case "fail":
			rep.Failures++
			rep.OK = false
		}
	}

	// 1. Binary & platform.
	add(DoctorCheck{
		Name:   "binary",
		Status: "ok",
		Detail: fmt.Sprintf("waconnect %s (%s/%s) at %s", mcp.Version, runtime.GOOS, runtime.GOARCH, exe),
	})

	// 2. Data directory & SQLite databases + permissions.
	if opts.DataDir == "" {
		add(DoctorCheck{Name: "data_dir", Status: "fail", Detail: "data directory not resolved"})
	} else if fi, err := os.Stat(opts.DataDir); err != nil {
		add(DoctorCheck{
			Name:   "data_dir",
			Status: "warn",
			Detail: fmt.Sprintf("%s does not exist yet (not initialized)", opts.DataDir),
			Fix:    "Run `waconnect connect` to initialize and wire your AI clients.",
		})
	} else if !fi.IsDir() {
		add(DoctorCheck{Name: "data_dir", Status: "fail", Detail: fmt.Sprintf("%s is not a directory", opts.DataDir)})
	} else {
		add(DoctorCheck{Name: "data_dir", Status: "ok", Detail: opts.DataDir})
	}

	cfg, cfgErr := LoadConfig(opts.DataDir, "")
	if cfgErr == nil {
		// Check SQLite (-wal/-shm) & tokens.json file permissions (Unix) and privacy firewall state.
		permIssues := checkDBPermissions(cfg.AppDBPath(), cfg.SessionDBPath(), cfg.TokensPath())
		if len(permIssues) > 0 {
			add(DoctorCheck{
				Name:   "db_permissions",
				Status: "warn",
				Detail: strings.Join(permIssues, "; "),
				Fix:    "Restart waconnect (`waconnect restart`) or run `chmod 600` to tighten SQLite/token files to 0600.",
			})
		} else if fileExists(cfg.AppDBPath()) || fileExists(cfg.SessionDBPath()) || fileExists(cfg.TokensPath()) {
			add(DoctorCheck{Name: "db_permissions", Status: "ok", Detail: "SQLite databases and token files present with private permissions"})
		}

		// Read-only SQLite summary (firewall mode & synced counts) if DB exists.
		if fileExists(cfg.AppDBPath()) {
			if database, err := db.OpenReadOnly(cfg.AppDBPath()); err == nil {
				st := database.Stats(ctx)
				fwMode := database.FirewallMode()
				allowed, _ := database.AllowedChats(ctx)
				_ = database.Close()
				add(DoctorCheck{
					Name:   "database",
					Status: "ok",
					Detail: fmt.Sprintf("%d chats, %d messages, %d contacts | firewall=%s (%d allowed, %d blocked)",
						st.Chats, st.Messages, st.Contacts, fwMode, len(allowed), st.BlockedChats),
				})
			} else {
				add(DoctorCheck{
					Name:   "database",
					Status: "fail",
					Detail: fmt.Sprintf("failed to open waconnect.db: %v", err),
				})
			}
		}

		// 3. Daemon health & WhatsApp session.
		hCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		meta, _ := ReadDaemonMeta(cfg.DataDir)
		baseURL := cfg.BaseURL()
		if meta != nil && meta.BaseURL() != "" {
			baseURL = meta.BaseURL()
		}
		h, hErr := CheckHealth(hCtx, baseURL)
		cancel()
		switch {
		case hErr != nil || h == nil || !HealthMatchesDataDir(h, cfg.DataDir, true):
			fixCmd := "waconnect connect"
			if opts.Profile != "" {
				fixCmd = "waconnect connect --profile " + opts.Profile
			}
			add(DoctorCheck{
				Name:   "daemon",
				Status: "warn",
				Detail: fmt.Sprintf("daemon not running for %s", profileName),
				Fix:    "Start it automatically via any MCP call, or run `" + fixCmd + "`.",
			})
		default:
			verNote := ""
			st := "ok"
			fix := ""
			if h.Version != "" && h.Version != mcp.Version {
				st = "warn"
				verNote = fmt.Sprintf(" (daemon v%s != CLI v%s)", h.Version, mcp.Version)
				fix = "Run `waconnect restart` to load the newer binary without re-linking WhatsApp."
			}
			add(DoctorCheck{
				Name:   "daemon",
				Status: st,
				Detail: fmt.Sprintf("running at %s%s", baseURL, verNote),
				Fix:    fix,
			})
			switch {
			case !h.Paired:
				add(DoctorCheck{
					Name:   "whatsapp",
					Status: "warn",
					Detail: fmt.Sprintf("not paired (state=%s)", h.State),
					Fix:    "Run `waconnect pair` (or call `wa_pair` in your AI client) to scan QR or pair by phone.",
				})
			case !h.Connected:
				add(DoctorCheck{
					Name:   "whatsapp",
					Status: "warn",
					Detail: fmt.Sprintf("paired but currently %s", h.State),
					Fix:    "Check internet connectivity or run `waconnect status` for details.",
				})
			default:
				add(DoctorCheck{
					Name:   "whatsapp",
					Status: "ok",
					Detail: fmt.Sprintf("paired & connected (state=%s)", h.State),
				})
			}
		}
	}

	// 4. Optional media tooling: ffmpeg, Whisper transcriber, local TTS.
	if p, err := lookPath("ffmpeg"); err == nil {
		add(DoctorCheck{Name: "ffmpeg", Status: "ok", Detail: "found at " + p + " (voice notes, video keyframes, MP4 call mux)"})
	} else {
		installHint := "Install ffmpeg (macOS: `brew install ffmpeg`, Windows: `winget install Gyan.FFmpeg`, Linux: `sudo apt install ffmpeg`)."
		add(DoctorCheck{
			Name:   "ffmpeg",
			Status: "warn",
			Detail: "not found on PATH (optional — needed for MP3/WAV voice note conversion and video keyframes)",
			Fix:    installHint,
		})
	}

	if customTx := strings.TrimSpace(os.Getenv("WACONNECT_TRANSCRIBE_CMD")); customTx != "" {
		add(DoctorCheck{Name: "transcription", Status: "ok", Detail: "configured via WACONNECT_TRANSCRIBE_CMD"})
	} else {
		foundTx := ""
		for _, bin := range []string{"whisper-cli", "whisper-cpp", "mlx_whisper", "whisper"} {
			if p, err := lookPath(bin); err == nil {
				foundTx = bin + " (" + p + ")"
				break
			}
		}
		if foundTx != "" {
			add(DoctorCheck{Name: "transcription", Status: "ok", Detail: "local transcriber ready: " + foundTx})
		} else {
			add(DoctorCheck{
				Name:   "transcription",
				Status: "warn",
				Detail: "no local Whisper CLI found (optional — needed for voice note & call transcription)",
				Fix:    "Install whisper-cpp (`brew install whisper-cpp`) or openai-whisper (`pip install openai-whisper`), or set WACONNECT_TRANSCRIBE_CMD.",
			})
		}
	}

	ttsDetail := detectLocalTTS(lookPath)
	if ttsDetail != "" {
		add(DoctorCheck{Name: "tts", Status: "ok", Detail: ttsDetail + " (for wa_call speak)"})
	} else {
		add(DoctorCheck{
			Name:   "tts",
			Status: "warn",
			Detail: "no local TTS engine detected (optional — needed for wa_call action='speak')",
			Fix:    "Install `espeak-ng` on Linux or set WACONNECT_TTS_CMD.",
		})
	}

	// 5. Detected AI MCP clients and whether waconnect is configured in each.
	targets := DetectInstalledTargets(home)
	if len(targets) == 0 {
		add(DoctorCheck{
			Name:   "mcp_clients",
			Status: "warn",
			Detail: "no supported AI MCP client config detected in " + home,
			Fix:    "Run `waconnect connect --agent <client>` once your AI app is installed.",
		})
	} else {
		var wired, unwired []string
		serverName := ProfileServerName(opts.Profile)
		for _, t := range targets {
			res := ConfigureTargetForProfile(t, home, exe, "http://127.0.0.1:18742/mcp", "check", opts.Profile, true)
			if res.ConfigPath != "" && configMentionsServer(res.ConfigPath, serverName) {
				wired = append(wired, t)
			} else {
				unwired = append(unwired, t)
			}
		}
		if len(unwired) == 0 {
			add(DoctorCheck{Name: "mcp_clients", Status: "ok", Detail: fmt.Sprintf("wired (%d): %s", len(wired), strings.Join(wired, ", "))})
		} else {
			detail := fmt.Sprintf("wired: [%s] | not wired: [%s]", strings.Join(wired, ", "), strings.Join(unwired, ", "))
			add(DoctorCheck{
				Name:   "mcp_clients",
				Status: "warn",
				Detail: detail,
				Fix:    "Run `waconnect connect` to configure remaining detected AI clients.",
			})
		}
	}

	// 6. OS autostart service.
	if svcInfo, err := GetServiceStatus(runtime.GOOS, opts.HomeDir, opts.Profile); err == nil {
		if svcInfo.Installed {
			add(DoctorCheck{Name: "autostart", Status: "ok", Detail: "installed at " + svcInfo.Path})
		} else {
			add(DoctorCheck{
				Name:   "autostart",
				Status: "ok",
				Detail: "on-demand mode (auto-starts on first MCP call; run `waconnect service install` for boot autostart)",
			})
		}
	}

	return rep
}

func checkDBPermissions(paths ...string) []string {
	if runtime.GOOS == "windows" {
		return nil
	}
	seen := make(map[string]bool, len(paths)*3)
	expanded := make([]string, 0, len(paths)*3)
	addPath := func(p string) {
		if p == "" || seen[p] {
			return
		}
		seen[p] = true
		expanded = append(expanded, p)
	}
	for _, p := range paths {
		addPath(p)
		if strings.HasSuffix(strings.ToLower(p), ".db") {
			addPath(p + "-wal")
			addPath(p + "-shm")
		}
	}
	var issues []string
	for _, p := range expanded {
		if fi, err := os.Stat(p); err == nil && fi.Mode().IsRegular() {
			if perm := fi.Mode().Perm(); perm&0o077 != 0 {
				issues = append(issues, fmt.Sprintf("%s has mode %04o (should be 0600)", filepath.Base(p), perm))
			}
		}
	}
	return issues
}

func detectLocalTTS(lookPath func(string) (string, error)) string {
	if strings.TrimSpace(os.Getenv("WACONNECT_TTS_CMD")) != "" {
		return "WACONNECT_TTS_CMD"
	}
	switch runtime.GOOS {
	case "darwin":
		if p, err := lookPath("say"); err == nil {
			return "macOS say (" + p + ")"
		}
	case "windows":
		for _, ps := range []string{"powershell.exe", "powershell"} {
			if p, err := lookPath(ps); err == nil {
				return "Windows System.Speech (" + p + ")"
			}
		}
	}
	for _, bin := range []string{"espeak-ng", "espeak"} {
		if p, err := lookPath(bin); err == nil {
			return bin + " (" + p + ")"
		}
	}
	return ""
}

func configMentionsServer(path, serverName string) bool {
	serverName = strings.TrimSpace(serverName)
	if serverName == "" {
		return false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".json", ".jsonc":
		var doc map[string]any
		if json.Unmarshal(stripJSONC(raw), &doc) == nil {
			return jsonHasServerKey(doc, serverName)
		}
		return false
	case ".toml":
		tomlKey := strings.ReplaceAll(serverName, "-", "_")
		for _, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == fmt.Sprintf("[mcp_servers.%s]", tomlKey) ||
				trimmed == fmt.Sprintf(`[mcp_servers.%q]`, serverName) ||
				trimmed == fmt.Sprintf("[mcp_servers.%s]", serverName) {
				return true
			}
		}
		return false
	case ".yaml", ".yml":
		prefix := serverName + ":"
		for _, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == prefix || strings.HasPrefix(trimmed, prefix+" ") {
				return true
			}
		}
		return false
	default:
		return strings.Contains(string(raw), `"`+serverName+`"`)
	}
}

func jsonHasServerKey(obj map[string]any, serverName string) bool {
	for k, v := range obj {
		sub, ok := v.(map[string]any)
		if !ok {
			continue
		}
		if k == serverName {
			return true
		}
		if jsonHasServerKey(sub, serverName) {
			return true
		}
	}
	return false
}
