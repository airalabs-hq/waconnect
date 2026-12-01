package connector

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// TargetResult reports how a specific AI agent was configured (or what snippet to paste).
type TargetResult struct {
	Agent         string         `json:"agent"`
	Transport     string         `json:"transport"` // http or stdio
	ConfigPath    string         `json:"config_path,omitempty"`
	Applied       bool           `json:"applied"`
	VerifiedTools []string       `json:"verified_tools,omitempty"`
	ReloadHint    string         `json:"reload_hint,omitempty"`
	Error         string         `json:"error,omitempty"`
	HTTPConfig    map[string]any `json:"http_config,omitempty"`
	StdioConfig   map[string]any `json:"stdio_config,omitempty"`
}

// SupportedTargets lists all first-class AI clients that waconnect can auto-wire.
var SupportedTargets = []string{
	"claude-code",
	"claude-desktop",
	"cursor",
	"antigravity",
	"codex",
	"gemini-cli",
	"vscode",
	"openclaw",
}

// DetectInstalledTargets inspects standard local config paths and environment hints
// to find which AI agents are present on this machine.
func DetectInstalledTargets(home string) []string {
	var found []string
	seen := map[string]bool{}
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			found = append(found, name)
		}
	}

	// 1. Check active calling-agent environment hints first.
	if os.Getenv("CLAUDECODE") != "" || os.Getenv("CLAUDE_CODE_ENTRYPOINT") != "" {
		add("claude-code")
	}
	if os.Getenv("CURSOR_TRACE_ID") != "" || os.Getenv("CURSOR_AGENT") != "" {
		add("cursor")
	}
	if os.Getenv("CODEX_SANDBOX") != "" || os.Getenv("CODEX_HOME") != "" {
		add("codex")
	}
	if os.Getenv("ANTIGRAVITY_CLI") != "" || dirExists(filepath.Join(home, ".gemini", "antigravity")) {
		add("antigravity")
	}

	// 2. Probe installed binaries & config directories.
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

	if len(found) == 0 {
		found = append(found, "generic")
	}
	return found
}

// ConfigureTarget writes (or previews when dryRun=true) the MCP server config for the given AI agent.
func ConfigureTarget(target, home, exePath, mcpURL, token string, dryRun bool) TargetResult {
	target = normalizeTarget(target)

	httpSnippet := map[string]any{
		"type": "http",
		"url":  mcpURL,
		"headers": map[string]string{
			"Authorization": "Bearer " + token,
		},
	}
	stdioSnippet := map[string]any{
		"command": exePath,
		"args":    []string{"stdio", "--endpoint", mcpURL, "--token", token},
	}

	res := TargetResult{
		Agent:       target,
		HTTPConfig:  httpSnippet,
		StdioConfig: stdioSnippet,
	}

	switch target {
	case "claude-code":
		res.Transport = "http"
		cfgPath := filepath.Join(home, ".claude.json")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Restart or open a new Claude Code session (or run /mcp)."
		if dryRun {
			return res
		}
		if _, err := exec.LookPath("claude"); err == nil {
			_ = exec.Command("claude", "mcp", "remove", "whatsapp", "-s", "user").Run()
			cmd := exec.Command("claude", "mcp", "add", "--transport", "http", "--scope", "user",
				"whatsapp", mcpURL, "--header", "Authorization: Bearer "+token)
			if out, err := cmd.CombinedOutput(); err == nil {
				res.Applied = true
				return res
			} else {
				// Fall back to direct JSON merge into ~/.claude.json if CLI fails.
				if mergeErr := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", httpSnippet); mergeErr == nil {
					res.Applied = true
					return res
				}
				res.Error = fmt.Sprintf("claude mcp add failed (%v: %s)", err, strings.TrimSpace(string(out)))
				return res
			}
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", httpSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "claude-desktop":
		res.Transport = "stdio"
		cfgPath := claudeDesktopConfigPath(home)
		res.ConfigPath = cfgPath
		res.ReloadHint = "Quit and reopen Claude Desktop to load the whatsapp MCP server."
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", stdioSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "cursor":
		res.Transport = "http"
		cfgPath := filepath.Join(home, ".cursor", "mcp.json")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Cursor automatically reloads ~/.cursor/mcp.json (or toggle in Settings → MCP)."
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", httpSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "antigravity":
		res.Transport = "stdio"
		cfgPath := filepath.Join(home, ".gemini", "antigravity", "mcp_config.json")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Reload MCP servers in Antigravity to activate whatsapp tools."
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", stdioSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "gemini-cli":
		res.Transport = "http"
		cfgPath := filepath.Join(home, ".gemini", "settings.json")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Start a new Gemini CLI session (or run /mcp)."
		geminiEntry := map[string]any{
			"httpUrl": mcpURL,
			"headers": map[string]string{
				"Authorization": "Bearer " + token,
			},
		}
		res.HTTPConfig = geminiEntry
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", geminiEntry); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "vscode":
		res.Transport = "http"
		cfgPath := vscodeMCPConfigPath(home)
		res.ConfigPath = cfgPath
		res.ReloadHint = "Open VS Code Copilot Chat → MCP Servers and click Start on whatsapp."
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "servers", "whatsapp", httpSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "codex":
		res.Transport = "stdio"
		cfgPath := filepath.Join(home, ".codex", "config.toml")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Start a new Codex session to pick up [mcp_servers.whatsapp]."
		if dryRun {
			return res
		}
		if err := upsertCodexTOML(cfgPath, exePath, mcpURL, token); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	case "openclaw":
		res.Transport = "http"
		cfgPath := filepath.Join(home, ".openclaw", "mcp.json")
		res.ConfigPath = cfgPath
		res.ReloadHint = "Reload OpenClaw MCP configuration to enable whatsapp tools."
		if dryRun {
			return res
		}
		if err := upsertJSONServer(cfgPath, "mcpServers", "whatsapp", httpSnippet); err != nil {
			res.Error = err.Error()
		} else {
			res.Applied = true
		}

	default:
		res.Transport = "http"
		res.ReloadHint = "Add http_config (Streamable HTTP) or stdio_config to your agent's MCP config."
	}

	return res
}

func normalizeTarget(t string) string {
	s := strings.ToLower(strings.TrimSpace(t))
	switch s {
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
	default:
		if s == "" {
			return "generic"
		}
		return s
	}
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

func vscodeMCPConfigPath(home string) string {
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Code", "User", "mcp.json")
	case "windows":
		if appData := os.Getenv("APPDATA"); appData != "" {
			return filepath.Join(appData, "Code", "User", "mcp.json")
		}
		return filepath.Join(home, "AppData", "Roaming", "Code", "User", "mcp.json")
	default:
		return filepath.Join(home, ".config", "Code", "User", "mcp.json")
	}
}

// upsertJSONServer safely merges a single MCP server entry into a JSON config file,
// creating parent dirs if needed and preserving all existing keys untouched.
func upsertJSONServer(path, rootKey, serverName string, entry map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return fmt.Errorf("existing config %s is not valid JSON: %w", path, err)
		}
		// Keep a one-time backup before first write.
		bak := path + ".waconnect.bak"
		if !fileExists(bak) {
			_ = os.WriteFile(bak, raw, 0o600)
		}
	}

	servers, ok := doc[rootKey].(map[string]any)
	if !ok || servers == nil {
		servers = map[string]any{}
	}
	servers[serverName] = entry
	doc[rootKey] = servers

	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')

	tmp := path + ".waconnect.tmp"
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// upsertCodexTOML writes or replaces the `[mcp_servers.whatsapp]` block cleanly in ~/.codex/config.toml.
func upsertCodexTOML(path, exePath, mcpURL, token string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	const beginMarker = "# BEGIN waconnect"
	const endMarker = "# END waconnect"

	block := fmt.Sprintf("%s\n[mcp_servers.whatsapp]\ncommand = %q\nargs = [\"stdio\", \"--endpoint\", %q, \"--token\", %q]\n%s\n",
		beginMarker, exePath, mcpURL, token, endMarker)

	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
		bak := path + ".waconnect.bak"
		if !fileExists(bak) {
			_ = os.WriteFile(bak, raw, 0o600)
		}
	}

	if start := strings.Index(existing, beginMarker); start != -1 {
		if end := strings.Index(existing[start:], endMarker); end != -1 {
			endIdx := start + end + len(endMarker)
			if endIdx < len(existing) && existing[endIdx] == '\n' {
				endIdx++
			}
			existing = existing[:start] + block + existing[endIdx:]
			return os.WriteFile(path, []byte(existing), 0o600)
		}
	}

	if existing != "" && !strings.HasSuffix(existing, "\n") {
		existing += "\n"
	}
	if existing != "" {
		existing += "\n"
	}
	return os.WriteFile(path, []byte(existing+block), 0o600)
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func dirExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.IsDir()
}
