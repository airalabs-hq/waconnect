package connector_test

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/airalabs-hq/waconnect/internal/connector"
)

func TestPickAvailableLoopbackAddrSkipsBusyPort(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	busyAddr := ln.Addr().String()
	picked, err := connector.PickAvailableLoopbackAddr(busyAddr)
	if err != nil {
		t.Fatalf("PickAvailableLoopbackAddr failed: %v", err)
	}
	if picked == busyAddr {
		t.Fatalf("expected a different port than occupied %s", busyAddr)
	}
}

func TestConfigureTargetsPreservesExistingConfigs(t *testing.T) {
	home := t.TempDir()

	// Seed an existing Cursor config with another MCP server to verify non-destructive merge.
	cursorPath := filepath.Join(home, ".cursor", "mcp.json")
	_ = os.MkdirAll(filepath.Dir(cursorPath), 0o755)
	_ = os.WriteFile(cursorPath, []byte(`{"mcpServers":{"existing":{"command":"foo"}}}`), 0o600)

	res := connector.ConfigureTarget("cursor", home, "/usr/local/bin/waconnect", "http://127.0.0.1:8787/mcp", "wac_secret", false)
	if !res.Applied || res.Error != "" {
		t.Fatalf("cursor configure failed: %+v", res)
	}

	raw, err := os.ReadFile(cursorPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc["mcpServers"]["existing"]; !ok {
		t.Fatal("existing MCP server entry was clobbered")
	}
	if _, ok := doc["mcpServers"]["whatsapp"]; !ok {
		t.Fatal("whatsapp MCP server entry was not added")
	}

	// Verify Codex TOML upsert is idempotent.
	codexRes1 := connector.ConfigureTarget("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:8787/mcp", "wac_tok1", false)
	codexRes2 := connector.ConfigureTarget("codex", home, "/usr/local/bin/waconnect", "http://127.0.0.1:8787/mcp", "wac_tok2", false)
	if !codexRes1.Applied || !codexRes2.Applied {
		t.Fatalf("codex configure failed: %+v / %+v", codexRes1, codexRes2)
	}
	tomlRaw, err := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(tomlRaw), "[mcp_servers.whatsapp]") != 1 || !strings.Contains(string(tomlRaw), "wac_tok2") {
		t.Fatalf("codex TOML was not idempotently updated:\n%s", string(tomlRaw))
	}
}
