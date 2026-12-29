package setup_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/airalabs-hq/waconnect/internal/setup"
)

func TestServiceRenderAndInstallLifecycle(t *testing.T) {
	home := t.TempDir()
	dataDir := filepath.Join(home, ".waconnect", "profiles", "work")
	t.Setenv("APPDATA", filepath.Join(home, "AppData", "Roaming"))

	spec := setup.ServiceSpec{
		HomeDir:        home,
		DataDir:        dataDir,
		Profile:        "work",
		ExePath:        "/usr/local/bin/waconnect",
		AutoTranscribe: true,
		SkipActivate:   true,
	}

	// 1. macOS LaunchAgent plist.
	macInfo, err := setup.InstallServiceForOS("darwin", spec)
	if err != nil || !macInfo.Installed {
		t.Fatalf("mac install failed: info=%+v err=%v", macInfo, err)
	}
	rawMac, err := os.ReadFile(macInfo.Path)
	if err != nil {
		t.Fatalf("read plist: %v", err)
	}
	if !strings.Contains(string(rawMac), "in.airaai.waconnect.work") ||
		!strings.Contains(string(rawMac), "--auto-transcribe") ||
		!strings.Contains(string(rawMac), "<key>RunAtLoad</key>") {
		t.Fatalf("unexpected macOS plist:\n%s", string(rawMac))
	}
	st, err := setup.GetServiceStatus("darwin", home, "work")
	if err != nil || !st.Installed {
		t.Fatalf("expected installed macOS status, got %+v err=%v", st, err)
	}
	unMac, err := setup.UninstallServiceForOS("darwin", spec)
	if err != nil || unMac.Installed {
		t.Fatalf("mac uninstall failed: info=%+v err=%v", unMac, err)
	}

	// 2. Linux systemd user unit.
	linInfo, err := setup.InstallServiceForOS("linux", spec)
	if err != nil || !linInfo.Installed {
		t.Fatalf("linux install failed: info=%+v err=%v", linInfo, err)
	}
	rawLin, err := os.ReadFile(linInfo.Path)
	if err != nil {
		t.Fatalf("read systemd unit: %v", err)
	}
	if !strings.Contains(string(rawLin), "ExecStart=") || !strings.Contains(string(rawLin), "--profile") {
		t.Fatalf("unexpected systemd unit:\n%s", string(rawLin))
	}
	_, _ = setup.UninstallServiceForOS("linux", spec)

	// 3. Windows silent Startup VBScript.
	winSpec := spec
	winSpec.ExePath = `C:\Users\alice\.local\bin\waconnect.exe`
	winInfo, err := setup.InstallServiceForOS("windows", winSpec)
	if err != nil || !winInfo.Installed || !strings.HasSuffix(winInfo.Path, ".vbs") {
		t.Fatalf("windows install failed: info=%+v err=%v", winInfo, err)
	}
	rawWin, err := os.ReadFile(winInfo.Path)
	if err != nil {
		t.Fatalf("read vbs: %v", err)
	}
	if !strings.Contains(string(rawWin), `WScript.Shell`) || !strings.Contains(string(rawWin), `, 0, False`) {
		t.Fatalf("unexpected Windows Startup VBS:\n%s", string(rawWin))
	}
	_, _ = setup.UninstallServiceForOS("windows", winSpec)
}
