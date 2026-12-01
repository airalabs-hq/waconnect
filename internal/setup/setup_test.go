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
	if strings.Count(string(tomlRaw), "[mcp_servers.whatsapp]") != 1 || !strings.Contains(string(tomlRaw), "wac_tok2") {
		t.Fatalf("codex TOML not idempotently updated:\n%s", string(tomlRaw))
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
}
