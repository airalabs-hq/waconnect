package setup_test

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
}
