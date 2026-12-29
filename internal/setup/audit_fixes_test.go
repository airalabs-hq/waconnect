package setup_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/setup"
)

func TestStableExecutablePath(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "homebrew arm64 cellar",
			in:   "/opt/homebrew/Cellar/waconnect/2.0.2/bin/waconnect",
			want: "/opt/homebrew/bin/waconnect",
		},
		{
			name: "homebrew intel cellar",
			in:   "/usr/local/Cellar/waconnect/2.0.3/bin/waconnect",
			want: "/usr/local/bin/waconnect",
		},
		{
			name: "homebrew linuxbrew cellar",
			in:   "/home/linuxbrew/.linuxbrew/Cellar/waconnect/2.1.0/bin/waconnect",
			want: "/home/linuxbrew/.linuxbrew/bin/waconnect",
		},
		{
			name: "homebrew stable already",
			in:   "/opt/homebrew/bin/waconnect",
			want: "/opt/homebrew/bin/waconnect",
		},
		{
			name: "scoop versioned",
			in:   `C:\Users\alice\scoop\apps\waconnect\2.0.2\waconnect.exe`,
			want: `C:\Users\alice\scoop\apps\waconnect\current\waconnect.exe`,
		},
		{
			name: "scoop current preserved",
			in:   `C:\Users\alice\scoop\apps\waconnect\current\waconnect.exe`,
			want: `C:\Users\alice\scoop\apps\waconnect\current\waconnect.exe`,
		},
		{
			name: "scoop shim preserved",
			in:   `C:\Users\alice\scoop\shims\waconnect.exe`,
			want: `C:\Users\alice\scoop\shims\waconnect.exe`,
		},
		{
			name: "regular unix path",
			in:   "/Users/alice/.local/bin/waconnect",
			want: "/Users/alice/.local/bin/waconnect",
		},
		{
			name: "regular windows path",
			in:   `C:\Users\alice\AppData\Local\waconnect\bin\waconnect.exe`,
			want: `C:\Users\alice\AppData\Local\waconnect\bin\waconnect.exe`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := setup.StableExecutablePath(tc.in); got != tc.want {
				t.Fatalf("StableExecutablePath(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestRenderLaunchdPlistPATHAndStableExeAndServiceLogPerms(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".waconnect")
	spec := setup.ServiceSpec{
		HomeDir:      home,
		DataDir:      dataDir,
		ExePath:      "/opt/homebrew/Cellar/waconnect/2.0.2/bin/waconnect",
		SkipActivate: true,
	}

	plist := setup.RenderLaunchdPlist(spec)
	if !strings.Contains(plist, "<key>EnvironmentVariables</key>") ||
		!strings.Contains(plist, "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin") {
		t.Fatalf("RenderLaunchdPlist missing EnvironmentVariables PATH:\n%s", plist)
	}
	if !strings.Contains(plist, "<string>/opt/homebrew/bin/waconnect</string>") ||
		strings.Contains(plist, "/Cellar/") {
		t.Fatalf("RenderLaunchdPlist did not rewrite Homebrew Cellar path to stable bin:\n%s", plist)
	}

	if _, err := setup.InstallServiceForOS("darwin", spec); err != nil {
		t.Fatalf("InstallServiceForOS(darwin): %v", err)
	}
	if runtime.GOOS != "windows" {
		logPath := filepath.Join(dataDir, "service.log")
		fi, err := os.Stat(logPath)
		if err != nil {
			t.Fatalf("stat service.log: %v", err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected service.log pre-created with 0600, got %04o", fi.Mode().Perm())
		}
	}
}

func TestServiceFilePathWindowsHonorsExplicitHomeDir(t *testing.T) {
	// Even when APPDATA points elsewhere, an explicit homeDir parameter MUST be honored.
	t.Setenv("APPDATA", filepath.Join(t.TempDir(), "ShouldNotBeUsed"))
	explicitHome := filepath.Join(t.TempDir(), "custom-home")

	got, err := setup.ServiceFilePath("windows", explicitHome, "work")
	if err != nil {
		t.Fatalf("ServiceFilePath: %v", err)
	}
	want := filepath.Join(explicitHome, "AppData", "Roaming", "Microsoft", "Windows", "Start Menu", "Programs", "Startup", "waconnect-work.cmd")
	if got != want {
		t.Fatalf("ServiceFilePath(windows, explicitHome) = %q, want %q", got, want)
	}
}

func TestOpenClawWiringNestedMCPServers(t *testing.T) {
	home := t.TempDir()
	wantPath := filepath.Join(home, ".openclaw", "openclaw.json")

	resDef := setup.ConfigureTargetForProfile("openclaw", home, "/opt/homebrew/Cellar/waconnect/2.0.2/bin/waconnect", "http://127.0.0.1:18742/mcp", "tok_def", "", false)
	if !resDef.Applied || resDef.Error != "" || resDef.ConfigPath != wantPath {
		t.Fatalf("openclaw default configure failed: %+v", resDef)
	}
	resWork := setup.ConfigureTargetForProfile("openclaw", home, "/opt/homebrew/Cellar/waconnect/2.0.2/bin/waconnect", "http://127.0.0.1:18743/mcp", "tok_work", "work", false)
	if !resWork.Applied || resWork.Error != "" || resWork.ConfigPath != wantPath {
		t.Fatalf("openclaw work configure failed: %+v", resWork)
	}

	raw, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatalf("read openclaw.json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal openclaw.json: %v\n%s", err, string(raw))
	}
	mcpMap, _ := doc["mcp"].(map[string]any)
	servers, _ := mcpMap["servers"].(map[string]any)
	if servers == nil || servers["whatsapp"] == nil || servers["whatsapp-work"] == nil {
		t.Fatalf("expected mcp.servers.whatsapp and mcp.servers.whatsapp-work in openclaw.json:\n%s", string(raw))
	}
	// Verify StableExecutablePath was also applied in ConfigureTargetForProfile.
	if strings.Contains(string(raw), "/Cellar/") || !strings.Contains(string(raw), "/opt/homebrew/bin/waconnect") {
		t.Fatalf("expected stable executable path in openclaw.json:\n%s", string(raw))
	}
}

func TestWildcardAddrNormalizationAndLoopbackValidation(t *testing.T) {
	cfgV4 := &setup.Config{DataDir: t.TempDir(), BindAddr: "0.0.0.0:18742"}
	if got := cfgV4.BaseURL(); got != "http://127.0.0.1:18742" {
		t.Fatalf("Config.BaseURL(0.0.0.0) = %q, want http://127.0.0.1:18742", got)
	}
	if got := cfgV4.MCPURL(); got != "http://127.0.0.1:18742/mcp" {
		t.Fatalf("Config.MCPURL(0.0.0.0) = %q, want http://127.0.0.1:18742/mcp", got)
	}

	cfgV6 := &setup.Config{DataDir: t.TempDir(), BindAddr: "[::]:18742"}
	if got := cfgV6.BaseURL(); got != "http://[::1]:18742" {
		t.Fatalf("Config.BaseURL([::]) = %q, want http://[::1]:18742", got)
	}

	meta := &setup.DaemonMeta{PID: 123, BindAddr: "0.0.0.0:19000"}
	if got := meta.BaseURL(); got != "http://127.0.0.1:19000" {
		t.Fatalf("DaemonMeta.BaseURL() = %q, want http://127.0.0.1:19000", got)
	}
	if got := meta.MCPURL(); got != "http://127.0.0.1:19000/mcp" {
		t.Fatalf("DaemonMeta.MCPURL() = %q, want http://127.0.0.1:19000/mcp", got)
	}

	// CheckHealth normalizes 0.0.0.0 -> 127.0.0.1 transparently.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "service": "waconnect", "version": mcp.Version, "state": "connected", "paired": true, "connected": true,
		})
	}))
	defer ts.Close()
	wildcardURL := strings.Replace(ts.URL, "127.0.0.1", "0.0.0.0", 1)
	if h, err := setup.CheckHealth(context.Background(), wildcardURL); err != nil || h == nil || !h.OK {
		t.Fatalf("CheckHealth(%q) failed: h=%+v err=%v", wildcardURL, h, err)
	}

	// Loopback URL validation accepts strict loopback hosts and rejects spoofed domains.
	for _, good := range []string{
		"http://127.0.0.1:18742/mcp",
		"http://localhost:18742/mcp",
		"http://[::1]:18742/mcp",
		setup.NormalizeClientURL("http://0.0.0.0:18742/mcp"),
	} {
		if !setup.IsLoopbackURL(good) {
			t.Fatalf("expected IsLoopbackURL(%q) = true", good)
		}
	}
	for _, bad := range []string{
		"http://127.0.0.1.evil.com/mcp",
		"http://127.0.0.1.evil.com:18742/mcp",
		"http://localhost.evil.com/mcp",
		"https://remote.example.com/mcp",
		"http://192.168.1.50:18742/mcp",
	} {
		if setup.IsLoopbackURL(bad) {
			t.Fatalf("expected IsLoopbackURL(%q) = false", bad)
		}
	}
}

func TestPreferredBindAddrCaseInsensitiveOnDarwinAndWindows(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" {
		t.Skip("case-insensitive path hashing applies to darwin and windows")
	}
	t.Setenv("WACONNECT_DIR", filepath.Join(t.TempDir(), "default"))
	a := setup.PreferredBindAddr("/Users/Alice/.waconnect/profiles/Work")
	b := setup.PreferredBindAddr("/users/alice/.waconnect/profiles/work")
	if a != b {
		t.Fatalf("expected case-insensitive PreferredBindAddr match on %s: %q vs %q", runtime.GOOS, a, b)
	}
}

func TestDoctorReadOnlyExactServerMatchAndSidecarPerms(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".waconnect")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}

	d, err := db.Open(filepath.Join(dataDir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	_ = d.Close()

	// Set env firewall override: RunDoctor uses OpenReadOnly so it must NOT mutate the DB.
	t.Setenv("WACONNECT_FIREWALL_MODE", "allowlist")

	// Create loose permissions on -wal and tokens.json (Unix).
	if runtime.GOOS != "windows" {
		_ = os.WriteFile(filepath.Join(dataDir, "waconnect.db-wal"), []byte{}, 0o644)
		_ = os.WriteFile(filepath.Join(dataDir, "tokens.json"), []byte(`{"full":"x","read_only":"y"}`), 0o644)
	}

	// Create Cursor config containing ONLY "whatsapp-work" (NOT default "whatsapp").
	cursorPath := filepath.Join(home, ".cursor", "mcp.json")
	_ = os.MkdirAll(filepath.Dir(cursorPath), 0o755)
	_ = os.WriteFile(cursorPath, []byte(`{"mcpServers":{"whatsapp-work":{"command":"/usr/local/bin/waconnect","args":["stdio","--profile","work"]}}}`), 0o600)

	rep := setup.RunDoctor(context.Background(), setup.DoctorOptions{
		HomeDir: home,
		DataDir: dataDir,
		Profile: "", // default profile expects exact "whatsapp"
		ExePath: "/usr/local/bin/waconnect",
		LookPath: func(bin string) (string, error) {
			return "", os.ErrNotExist
		},
	})

	byName := map[string]setup.DoctorCheck{}
	for _, c := range rep.Checks {
		byName[c.Name] = c
	}

	// Verify doctor did NOT mutate firewall_mode to allowlist in waconnect.db.
	dbCheck := byName["database"]
	if dbCheck.Status != "ok" || !strings.Contains(dbCheck.Detail, "firewall=blocklist") {
		t.Fatalf("expected doctor OpenReadOnly to keep firewall=blocklist without mutating DB, got %+v", dbCheck)
	}

	// Verify cursor is NOT falsely reported as wired for default profile "whatsapp".
	mcpCheck := byName["mcp_clients"]
	_, notWiredPart, hasNotWired := strings.Cut(mcpCheck.Detail, "not wired:")
	if mcpCheck.Status != "warn" || !hasNotWired || !strings.Contains(notWiredPart, "cursor") {
		t.Fatalf("expected cursor to be unwired for default profile when only whatsapp-work exists, got %+v", mcpCheck)
	}

	// Verify loose -wal and tokens.json permissions were flagged on Unix.
	if runtime.GOOS != "windows" {
		permCheck := byName["db_permissions"]
		if permCheck.Status != "warn" || !strings.Contains(permCheck.Detail, "waconnect.db-wal") || !strings.Contains(permCheck.Detail, "tokens.json") {
			t.Fatalf("expected db_permissions warn for -wal and tokens.json, got %+v", permCheck)
		}
	}

	// Now check profile="work": cursor SHOULD appear under wired for whatsapp-work.
	repWork := setup.RunDoctor(context.Background(), setup.DoctorOptions{
		HomeDir: home,
		DataDir: dataDir,
		Profile: "work",
		ExePath: "/usr/local/bin/waconnect",
		LookPath: func(bin string) (string, error) {
			return "", os.ErrNotExist
		},
	})
	var workMCP setup.DoctorCheck
	for _, c := range repWork.Checks {
		if c.Name == "mcp_clients" {
			workMCP = c
		}
	}
	wiredPart, _, _ := strings.Cut(workMCP.Detail, "|")
	if !strings.Contains(wiredPart, "cursor") {
		t.Fatalf("expected cursor to be wired for profile=work, got %+v", workMCP)
	}
}
