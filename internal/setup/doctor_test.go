package setup_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/setup"
)

func TestRunDoctorDiagnostics(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".waconnect")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Create a valid local DB so doctor exercises database & firewall checks.
	d, err := db.Open(filepath.Join(dataDir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	_ = d.Close()

	// Spin up a mock daemon healthz endpoint and record daemon.json.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "service": "waconnect", "version": mcp.Version,
			"data_dir": dataDir, "state": "connected", "paired": true, "connected": true,
		})
	}))
	defer ts.Close()
	addr := strings.TrimPrefix(ts.URL, "http://")
	if err := setup.WriteDaemonMeta(dataDir, setup.DaemonMeta{PID: os.Getpid(), BindAddr: addr, Version: mcp.Version}); err != nil {
		t.Fatal(err)
	}

	rep := setup.RunDoctor(context.Background(), setup.DoctorOptions{
		HomeDir: home,
		DataDir: dataDir,
		ExePath: "/usr/local/bin/waconnect",
		LookPath: func(bin string) (string, error) {
			if bin == "ffmpeg" || bin == "whisper-cli" || bin == "say" || bin == "powershell.exe" || bin == "espeak-ng" {
				return "/mock/bin/" + bin, nil
			}
			return "", os.ErrNotExist
		},
	})

	if !rep.OK || rep.Failures != 0 {
		t.Fatalf("expected healthy doctor report (0 failures), got %+v", rep)
	}
	byName := make(map[string]setup.DoctorCheck)
	for _, c := range rep.Checks {
		byName[c.Name] = c
	}
	for _, req := range []string{"binary", "data_dir", "database", "daemon", "whatsapp", "ffmpeg", "transcription", "tts"} {
		ch, ok := byName[req]
		if !ok || ch.Status != "ok" {
			t.Fatalf("expected check %q status=ok, got %+v (exists=%v)", req, ch, ok)
		}
	}
}
