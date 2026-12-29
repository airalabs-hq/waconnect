package setup_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/setup"
)

func TestPickAvailableLoopbackAddrAndPIDSafeMeta(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	busy := ln.Addr().String()
	picked, err := setup.PickAvailableLoopbackAddr(busy)
	if err != nil || picked == busy {
		t.Fatalf("expected free port different from %s, got %s (err=%v)", busy, picked, err)
	}

	dir := t.TempDir()
	_ = setup.WriteDaemonMeta(dir, setup.DaemonMeta{PID: 2222, BindAddr: "127.0.0.1:18742"})
	// Stale PID 1111 must NOT delete PID 2222's daemon.json.
	setup.RemoveDaemonMetaIfSelf(dir, 1111)
	if _, err := setup.ReadDaemonMeta(dir); err != nil {
		t.Fatal("stale PID deleted another daemon's metadata")
	}
	// Matching PID 2222 removes cleanly.
	setup.RemoveDaemonMetaIfSelf(dir, 2222)
	if _, err := setup.ReadDaemonMeta(dir); err == nil {
		t.Fatal("expected matching PID to remove daemon.json")
	}
}

func TestConfigureTargetsPreservesExistingConfigs(t *testing.T) {
	home := t.TempDir()
	cursorPath := filepath.Join(home, ".cursor", "mcp.json")
	_ = os.MkdirAll(filepath.Dir(cursorPath), 0o755)
	_ = os.WriteFile(cursorPath, []byte(`{"mcpServers":{"existing":{"command":"foo"}}}`), 0o600)

	res := setup.ConfigureTarget("cursor", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_secret", false)
	if !res.Applied || res.Error != "" {
		t.Fatalf("cursor configure failed: %+v", res)
	}
	raw, _ := os.ReadFile(cursorPath)
	var doc map[string]map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc["mcpServers"]["existing"]; !ok {
		t.Fatal("existing MCP server entry was clobbered")
	}
	if _, ok := doc["mcpServers"]["whatsapp"]; !ok {
		t.Fatal("whatsapp entry missing")
	}

	_ = setup.ConfigureTarget("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_tok1", false)
	_ = setup.ConfigureTarget("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_tok2", false)
	tomlRaw, _ := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if strings.Count(string(tomlRaw), "[mcp_servers.whatsapp]") != 1 || !strings.Contains(string(tomlRaw), `WACONNECT_TOKEN = "wac_tok2"`) || strings.Contains(string(tomlRaw), `"--token"`) {
		t.Fatalf("codex TOML not idempotently updated with env token:\n%s", string(tomlRaw))
	}

	claudePath := filepath.Join(home, ".claude.json")
	_ = os.WriteFile(claudePath, []byte(`{"mcpServers":{"other":{"type":"http","url":"http://127.0.0.1:9999"}}}`), 0o600)
	ccRes := setup.ConfigureTarget("claude-code", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_cc_tok", false)
	if !ccRes.Applied || ccRes.Error != "" {
		t.Fatalf("claude-code configure failed: %+v", ccRes)
	}
	ccRaw, _ := os.ReadFile(claudePath)
	if !strings.Contains(string(ccRaw), `"other"`) || !strings.Contains(string(ccRaw), `Bearer wac_cc_tok`) {
		t.Fatalf("claude-code config missing expected entries:\n%s", string(ccRaw))
	}

	// Antigravity 2.0 prefers ~/.gemini/config/mcp_config.json and passes WACONNECT_TOKEN via env.
	_ = os.MkdirAll(filepath.Join(home, ".gemini", "config"), 0o755)
	agyRes := setup.ConfigureTarget("antigravity", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_agy_secret", false)
	wantAgyPath := filepath.Join(home, ".gemini", "config", "mcp_config.json")
	if !agyRes.Applied || agyRes.ConfigPath != wantAgyPath {
		t.Fatalf("expected antigravity config at %s, got %+v", wantAgyPath, agyRes)
	}
	agyRaw, _ := os.ReadFile(wantAgyPath)
	if !strings.Contains(string(agyRaw), `"WACONNECT_TOKEN": "wac_agy_secret"`) || strings.Contains(string(agyRaw), `"--token"`) {
		t.Fatalf("expected token in env rather than CLI args:\n%s", string(agyRaw))
	}

	// Legacy Antigravity installs with only ~/.gemini/antigravity/mcp_config.json still update in place.
	legacyHome := t.TempDir()
	legacyPath := filepath.Join(legacyHome, ".gemini", "antigravity", "mcp_config.json")
	_ = os.MkdirAll(filepath.Dir(legacyPath), 0o755)
	_ = os.WriteFile(legacyPath, []byte(`{"mcpServers":{}}`), 0o600)
	legacyRes := setup.ConfigureTarget("antigravity", legacyHome, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "wac_legacy", false)
	if !legacyRes.Applied || legacyRes.ConfigPath != legacyPath {
		t.Fatalf("expected legacy antigravity fallback at %s, got %+v", legacyPath, legacyRes)
	}
}

func TestConfigureExtendedAgentTargets(t *testing.T) {
	home := t.TempDir()
	const exe = "/usr/local/bin/waconnect"
	const url = "http://127.0.0.1:18742/mcp"

	jsonTargets := []struct {
		target  string
		alias   string
		rootKey string
		tokKey  string
	}{
		{"windsurf", "codeium", "mcpServers", "WACONNECT_TOKEN"},
		{"opencode", "open-code", "mcp", "WACONNECT_TOKEN"},
		{"zed", "zed-editor", "context_servers", "WACONNECT_TOKEN"},
		{"cline", "claude-dev", "mcpServers", "WACONNECT_TOKEN"},
		{"kiro", "aws-kiro", "mcpServers", "WACONNECT_TOKEN"},
		{"trae", "trae-ide", "mcpServers", "WACONNECT_TOKEN"},
		{"roo-code", "roo", "mcpServers", "WACONNECT_TOKEN"},
		{"amp", "ampcode", "amp.mcpServers", "WACONNECT_TOKEN"},
		{"lmstudio", "lm-studio", "mcpServers", "WACONNECT_TOKEN"},
	}

	for _, tc := range jsonTargets {
		res := setup.ConfigureTarget(tc.alias, home, exe, url, "wac_"+tc.target, false)
		if !res.Applied || res.Error != "" || res.Agent != tc.target {
			t.Fatalf("%s (%s) configure failed: %+v", tc.target, tc.alias, res)
		}
		raw, err := os.ReadFile(res.ConfigPath)
		if err != nil {
			t.Fatalf("%s missing config file %s: %v", tc.target, res.ConfigPath, err)
		}
		var doc map[string]map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s invalid JSON in %s: %v\n%s", tc.target, res.ConfigPath, err, string(raw))
		}
		if _, ok := doc[tc.rootKey]["whatsapp"]; !ok {
			t.Fatalf("%s missing %s.whatsapp in %s:\n%s", tc.target, tc.rootKey, res.ConfigPath, string(raw))
		}
		if !strings.Contains(string(raw), "wac_"+tc.target) || !strings.Contains(string(raw), tc.tokKey) {
			t.Fatalf("%s missing env token in %s:\n%s", tc.target, res.ConfigPath, string(raw))
		}
	}

	// Goose YAML: preserves existing extensions and updates idempotently.
	gooseRes1 := setup.ConfigureTarget("block-goose", home, exe, url, "wac_goose_1", false)
	if !gooseRes1.Applied || gooseRes1.Error != "" || gooseRes1.Agent != "goose" {
		t.Fatalf("goose initial configure failed: %+v", gooseRes1)
	}
	// Prepend existing key + extension and ensure re-running preserves it without duplicating whatsapp.
	_ = os.WriteFile(gooseRes1.ConfigPath, []byte("GOOSE_PROVIDER: anthropic\nextensions:\n  developer:\n    enabled: true\n"), 0o600)
	_ = setup.ConfigureTarget("goose", home, exe, url, "wac_goose_2", false)
	_ = setup.ConfigureTarget("goose", home, exe, url, "wac_goose_3", false)
	gooseRaw, _ := os.ReadFile(gooseRes1.ConfigPath)
	s := string(gooseRaw)
	if !strings.Contains(s, "GOOSE_PROVIDER: anthropic") || !strings.Contains(s, "  developer:") || strings.Count(s, "  whatsapp:") != 1 || !strings.Contains(s, "wac_goose_3") {
		t.Fatalf("goose YAML not preserved/updated cleanly:\n%s", s)
	}

	// OpenClaw: writes ~/.openclaw/openclaw.json nested under mcp.servers.<name>, preserving sibling keys.
	ocPath := filepath.Join(home, ".openclaw", "openclaw.json")
	_ = os.MkdirAll(filepath.Dir(ocPath), 0o755)
	_ = os.WriteFile(ocPath, []byte(`{"gateway":{"port":18789},"mcp":{"servers":{"existing":{"command":"foo"}}}}`), 0o600)
	ocRes := setup.ConfigureTarget("openclaw", home, exe, url, "wac_openclaw", false)
	if !ocRes.Applied || ocRes.Error != "" || ocRes.ConfigPath != ocPath {
		t.Fatalf("openclaw configure failed: %+v", ocRes)
	}
	ocRaw, err := os.ReadFile(ocPath)
	if err != nil {
		t.Fatalf("read openclaw.json: %v", err)
	}
	var ocDoc map[string]any
	if err := json.Unmarshal(ocRaw, &ocDoc); err != nil {
		t.Fatalf("invalid openclaw.json: %v\n%s", err, string(ocRaw))
	}
	if ocDoc["gateway"] == nil {
		t.Fatalf("openclaw existing top-level keys clobbered:\n%s", string(ocRaw))
	}
	mcpObj, _ := ocDoc["mcp"].(map[string]any)
	serversObj, _ := mcpObj["servers"].(map[string]any)
	if serversObj["existing"] == nil || serversObj["whatsapp"] == nil {
		t.Fatalf("openclaw mcp.servers missing existing or whatsapp:\n%s", string(ocRaw))
	}
}

func TestMultiAccountProfilesIsolationAndConfigKeys(t *testing.T) {
	base := t.TempDir()
	t.Setenv("WACONNECT_DIR", base)

	// 1. Profile slug validation and isolated data directories
	defDir, defProf, err := setup.ProfileDataDir("", "default")
	if err != nil || defProf != "" || defDir != base {
		t.Fatalf("default profile mismatch: dir=%q prof=%q err=%v", defDir, defProf, err)
	}
	workDir, workProf, err := setup.ProfileDataDir("", "Work")
	if err != nil || workProf != "work" || workDir != filepath.Join(base, "profiles", "work") {
		t.Fatalf("work profile mismatch: dir=%q prof=%q err=%v", workDir, workProf, err)
	}
	if _, _, err := setup.ProfileDataDir("", "../escape"); err == nil {
		t.Fatal("expected path traversal profile name to fail")
	}

	// 2. Coexisting default + work profiles inside Cursor, Codex TOML, and Goose YAML
	home := t.TempDir()
	_ = setup.ConfigureTargetForProfile("cursor", home, "/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false)
	resWork := setup.ConfigureTargetForProfile("cursor", home, "/bin/waconnect", "http://127.0.0.1:18743/mcp", "tok_work", "work", false)
	if !resWork.Applied || resWork.ServerName != "whatsapp-work" {
		t.Fatalf("cursor work profile failed: %+v", resWork)
	}
	curRaw, _ := os.ReadFile(resWork.ConfigPath)
	if !strings.Contains(string(curRaw), `"whatsapp"`) || !strings.Contains(string(curRaw), `"whatsapp-work"`) {
		t.Fatalf("expected both default and work entries in cursor mcp.json:\n%s", string(curRaw))
	}

	_ = setup.ConfigureTargetForProfile("codex", home, "/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false)
	_ = setup.ConfigureTargetForProfile("codex", home, "/bin/waconnect", "http://127.0.0.1:18743/mcp", "tok_work", "work", false)
	tomlRaw, _ := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if !strings.Contains(string(tomlRaw), "[mcp_servers.whatsapp]") || !strings.Contains(string(tomlRaw), "[mcp_servers.whatsapp_work]") || !strings.Contains(string(tomlRaw), `WACONNECT_PROFILE = "work"`) {
		t.Fatalf("codex multi-profile TOML missing entries:\n%s", string(tomlRaw))
	}

	_ = setup.ConfigureTargetForProfile("goose", home, "/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false)
	gWork := setup.ConfigureTargetForProfile("goose", home, "/bin/waconnect", "http://127.0.0.1:18743/mcp", "tok_work", "work", false)
	gooseRaw, _ := os.ReadFile(gWork.ConfigPath)
	if !strings.Contains(string(gooseRaw), "  whatsapp:") || !strings.Contains(string(gooseRaw), "  whatsapp-work:") || !strings.Contains(string(gooseRaw), `WACONNECT_PROFILE: "work"`) {
		t.Fatalf("goose multi-profile YAML missing entries:\n%s", string(gooseRaw))
	}

	// 3. ListProfiles discovers default + named profiles
	_ = os.MkdirAll(workDir, 0o700)
	_, _ = setup.LoadOrCreateTokens(base)
	_, _ = setup.LoadOrCreateTokens(workDir)
	profiles, err := setup.ListProfiles(context.Background(), base)
	if err != nil || len(profiles) != 2 || profiles[0].Name != "default" || profiles[1].Name != "work" {
		t.Fatalf("unexpected ListProfiles: %+v err=%v", profiles, err)
	}
}

func TestMultiProfileDaemonOwnershipAndPreferredPorts(t *testing.T) {
	base := t.TempDir()
	t.Setenv("WACONNECT_DIR", base)

	workDir, _, err := setup.ProfileDataDir("", "work")
	if err != nil {
		t.Fatal(err)
	}
	salesDir, _, err := setup.ProfileDataDir("", "sales")
	if err != nil {
		t.Fatal(err)
	}
	_ = os.MkdirAll(workDir, 0o700)
	_ = os.MkdirAll(salesDir, 0o700)

	// 1. Default profile keeps DefaultBindAddr; named profiles get stable non-default ports.
	if got := setup.PreferredBindAddr(base); got != setup.DefaultBindAddr {
		t.Fatalf("expected default preferred addr %s, got %s", setup.DefaultBindAddr, got)
	}
	workAddr := setup.PreferredBindAddr(workDir)
	if workAddr == setup.DefaultBindAddr || !strings.HasPrefix(workAddr, "127.0.0.1:") {
		t.Fatalf("expected non-default loopback port for work profile, got %s", workAddr)
	}
	if workAddr2 := setup.PreferredBindAddr(workDir); workAddr2 != workAddr {
		t.Fatalf("expected deterministic preferred addr, got %s then %s", workAddr, workAddr2)
	}
	salesAddr := setup.PreferredBindAddr(salesDir)
	if salesAddr == setup.DefaultBindAddr || salesAddr == workAddr {
		t.Fatalf("expected distinct preferred addr for sales profile, got %s (work=%s)", salesAddr, workAddr)
	}

	// 2. HealthMatchesDataDir enforces profile data_dir ownership and legacy fallback rules.
	if !setup.HealthMatchesDataDir(&setup.Health{OK: true, Service: "waconnect", DataDir: workDir}, workDir, false) {
		t.Fatal("expected matching data_dir to verify ownership")
	}
	if setup.HealthMatchesDataDir(&setup.Health{OK: true, Service: "waconnect", DataDir: base}, workDir, true) {
		t.Fatal("must reject another profile's data_dir even when trustLegacy=true")
	}
	if setup.HealthMatchesDataDir(&setup.Health{OK: true, Service: "waconnect"}, workDir, false) {
		t.Fatal("must reject legacy empty data_dir when trustLegacy=false")
	}
	if !setup.HealthMatchesDataDir(&setup.Health{OK: true, Service: "waconnect"}, workDir, true) {
		t.Fatal("expected legacy empty data_dir accepted when trustLegacy=true")
	}

	// 3. Mock default daemon running with data_dir=base; stale work daemon.json pointing to
	// default's address must NOT mark work as running in ListProfiles, and EnsureDaemonRunning
	// must NOT hijack default's daemon for work.
	mockDefault := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "service": "waconnect", "version": mcp.Version,
			"data_dir": base, "state": "connected", "paired": true, "connected": true,
		})
	}))
	defer mockDefault.Close()
	mockAddr := strings.TrimPrefix(mockDefault.URL, "http://")

	_ = setup.WriteDaemonMeta(base, setup.DaemonMeta{PID: os.Getpid(), BindAddr: mockAddr, Version: mcp.Version})
	_ = setup.WriteDaemonMeta(workDir, setup.DaemonMeta{PID: 999999, BindAddr: mockAddr, Version: mcp.Version})

	profiles, err := setup.ListProfiles(context.Background(), base)
	if err != nil || len(profiles) != 3 {
		t.Fatalf("unexpected profiles: %+v err=%v", profiles, err)
	}
	byName := map[string]setup.ProfileInfo{}
	for _, p := range profiles {
		byName[p.Name] = p
	}
	if !byName["default"].Running || byName["default"].State != "connected" {
		t.Fatalf("expected default profile running, got %+v", byName["default"])
	}
	if byName["work"].Running || byName["work"].State != "stopped" {
		t.Fatalf("expected work profile with stale default addr to report stopped, got %+v", byName["work"])
	}
	if byName["sales"].Running || byName["sales"].State != "stopped" {
		t.Fatalf("expected sales profile to report stopped, got %+v", byName["sales"])
	}

	// EnsureDaemonRunning for default reuses mockDefault without spawning.
	defCfg, err := setup.LoadConfig(base, "")
	if err != nil {
		t.Fatal(err)
	}
	h, started, err := setup.EnsureDaemonRunning(context.Background(), defCfg, "/nonexistent-binary")
	if err != nil || started || h == nil || !h.Paired {
		t.Fatalf("expected default EnsureDaemonRunning to reuse own daemon, h=%+v started=%v err=%v", h, started, err)
	}

	// EnsureDaemonRunning for work with explicit addr pointing to default must fail instead of hijacking.
	workExplicitCfg, err := setup.LoadConfig(workDir, mockAddr)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := setup.EnsureDaemonRunning(context.Background(), workExplicitCfg, "/nonexistent-binary"); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("expected explicit addr collision error for work on default's port, got err=%v", err)
	}
}

func TestMultiProfileMarkerNonCollisionGooseAndCodex(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	_ = os.MkdirAll(filepath.Join(home, ".codex"), 0o755)
	_ = os.MkdirAll(filepath.Join(home, ".config", "goose"), 0o755)

	// Configure "work" profile FIRST, then "default" profile SECOND.
	// Previously `# BEGIN waconnect` prefix-matched `# BEGIN waconnect-work` and corrupted work!
	if r := setup.ConfigureTargetForProfile("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18750/mcp", "tok_work", "work", false); r.Error != "" {
		t.Fatal(r.Error)
	}
	if r := setup.ConfigureTargetForProfile("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false); r.Error != "" {
		t.Fatal(r.Error)
	}
	codexRaw, err := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	cs := string(codexRaw)
	if !strings.Contains(cs, "# BEGIN waconnect-work\n") || !strings.Contains(cs, "# BEGIN waconnect\n") ||
		!strings.Contains(cs, "tok_work") || !strings.Contains(cs, "tok_def") {
		t.Fatalf("Codex multi-profile config corrupted:\n%s", cs)
	}

	t.Setenv("APPDATA", filepath.Join(home, "AppData", "Roaming"))
	if r := setup.ConfigureTargetForProfile("goose", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18750/mcp", "tok_work", "work", false); r.Error != "" {
		t.Fatal(r.Error)
	}
	gooseRes := setup.ConfigureTargetForProfile("goose", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false)
	if gooseRes.Error != "" {
		t.Fatal(gooseRes.Error)
	}
	gooseRaw, err := os.ReadFile(gooseRes.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	gs := string(gooseRaw)
	if !strings.Contains(gs, "  # BEGIN waconnect-work\n") || !strings.Contains(gs, "  # BEGIN waconnect\n") ||
		!strings.Contains(gs, "tok_work") || !strings.Contains(gs, "tok_def") {
		t.Fatalf("Goose multi-profile config corrupted:\n%s", gs)
	}
}

func TestUpsertJSONCSupport(t *testing.T) {
	home := t.TempDir()
	t.Setenv("APPDATA", filepath.Join(home, "AppData", "Roaming"))
	zedPath := setup.ConfigureTarget("zed", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_jsonc", true).ConfigPath
	if err := os.MkdirAll(filepath.Dir(zedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	// JSONC with UTF-8 BOM, // line comments, /* block comments */, URL with // inside string, and trailing commas.
	jsonc := "\xef\xbb\xbf{\n  // User Zed settings\n  \"theme\": \"One Dark\", /* keep this */\n  \"homepage\": \"https://example.com//keep\",\n  \"context_servers\": {\n    \"existing\": { \"command\": \"echo\", },\n  },\n}\n"
	if err := os.WriteFile(zedPath, []byte(jsonc), 0o600); err != nil {
		t.Fatal(err)
	}
	res := setup.ConfigureTarget("zed", home, "/usr/local/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_jsonc", false)
	if !res.Applied || res.Error != "" {
		t.Fatalf("expected JSONC config to succeed, got %+v", res)
	}
	raw, err := os.ReadFile(res.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("output not valid JSON: %v\n%s", err, string(raw))
	}
	if doc["homepage"] != "https://example.com//keep" {
		t.Fatalf("URL inside string mangled by comment stripper: %v", doc["homepage"])
	}
	cs, _ := doc["context_servers"].(map[string]any)
	if cs["existing"] == nil || cs["whatsapp"] == nil {
		t.Fatalf("expected both existing and whatsapp context_servers, got %#v", cs)
	}
}

func TestDataDirLockExclusivityAndHandoff(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Unlocked dir reports unlocked immediately.
	if !setup.WaitDataDirUnlocked(ctx, dir, 50*time.Millisecond) {
		t.Fatal("expected fresh data dir to be unlocked")
	}

	// Acquire exclusive lock.
	lock1, err := setup.AcquireDataDirLock(ctx, dir, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("acquire lock1: %v", err)
	}
	if runtime.GOOS != "windows" {
		if fi, err := os.Stat(setup.LockPath(dir)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 on daemon.lock, got mode=%v err=%v", fi.Mode().Perm(), err)
		}
	}

	// Second caller cannot acquire while lock1 is held.
	if _, err := setup.AcquireDataDirLock(ctx, dir, 100*time.Millisecond); !errors.Is(err, setup.ErrDaemonAlreadyRunning) {
		t.Fatalf("expected ErrDaemonAlreadyRunning while locked, got %v", err)
	}
	if setup.WaitDataDirUnlocked(ctx, dir, 100*time.Millisecond) {
		t.Fatal("expected WaitDataDirUnlocked to return false while lock1 is held")
	}

	// Handoff: releasing lock1 asynchronously allows AcquireDataDirLock to succeed cleanly.
	go func() {
		time.Sleep(120 * time.Millisecond)
		_ = lock1.Release()
	}()
	lock2, err := setup.AcquireDataDirLock(ctx, dir, 2*time.Second)
	if err != nil {
		t.Fatalf("expected handoff AcquireDataDirLock to succeed after release, got %v", err)
	}
	if err := lock2.Release(); err != nil {
		t.Fatalf("release lock2: %v", err)
	}
	if !setup.WaitDataDirUnlocked(ctx, dir, 100*time.Millisecond) {
		t.Fatal("expected WaitDataDirUnlocked true after lock2 release")
	}
}
