package setup

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// ServiceSpec describes a user-level OS autostart service for a waconnect profile.
type ServiceSpec struct {
	HomeDir        string
	DataDir        string
	Profile        string
	ExePath        string
	AutoTranscribe bool
	// SkipActivate writes/removes the service definition file without calling launchctl/systemctl (for unit tests).
	SkipActivate bool
}

// ServiceInfo reports the installed state of a waconnect OS autostart service.
type ServiceInfo struct {
	Platform  string `json:"platform"`
	Installed bool   `json:"installed"`
	Path      string `json:"path"`
	Label     string `json:"label"`
}

// ServiceLabel returns the platform-appropriate identifier for a profile service.
func ServiceLabel(goos, profile string) string {
	norm := strings.TrimSpace(profile)
	switch goos {
	case "darwin":
		if norm == "" {
			return "in.airaai.waconnect"
		}
		return "in.airaai.waconnect." + norm
	case "linux":
		if norm == "" {
			return "waconnect.service"
		}
		return "waconnect-" + norm + ".service"
	default:
		if norm == "" {
			return "waconnect"
		}
		return "waconnect-" + norm
	}
}

// ServiceFilePath returns the user-level autostart file location for the given OS and home dir.
func ServiceFilePath(goos, homeDir, profile string) (string, error) {
	if strings.TrimSpace(homeDir) == "" {
		var err error
		homeDir, err = os.UserHomeDir()
		if err != nil {
			return "", err
		}
	}
	label := ServiceLabel(goos, profile)
	switch goos {
	case "darwin":
		return filepath.Join(homeDir, "Library", "LaunchAgents", label+".plist"), nil
	case "linux":
		return filepath.Join(homeDir, ".config", "systemd", "user", label), nil
	case "windows":
		appData := strings.TrimSpace(os.Getenv("APPDATA"))
		if appData == "" {
			appData = filepath.Join(homeDir, "AppData", "Roaming")
		}
		return filepath.Join(appData, "Microsoft", "Windows", "Start Menu", "Programs", "Startup", label+".vbs"), nil
	default:
		return "", fmt.Errorf("autostart service is not supported on OS %q", goos)
	}
}

func serviceServeArgs(spec ServiceSpec) []string {
	args := []string{"serve", "--dir", spec.DataDir}
	if spec.Profile != "" {
		args = append(args, "--profile", spec.Profile)
	}
	if spec.AutoTranscribe {
		args = append(args, "--auto-transcribe")
	}
	return args
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// RenderLaunchdPlist renders a macOS LaunchAgent plist for automatic user-login startup.
func RenderLaunchdPlist(spec ServiceSpec) string {
	label := ServiceLabel("darwin", spec.Profile)
	argv := append([]string{spec.ExePath}, serviceServeArgs(spec)...)
	var argsXML strings.Builder
	for _, a := range argv {
		fmt.Fprintf(&argsXML, "    <string>%s</string>\n", xmlEscape(a))
	}
	logPath := filepath.Join(spec.DataDir, "service.log")
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>%s</string>
  <key>ProgramArguments</key>
  <array>
%s  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <dict>
    <key>SuccessfulExit</key>
    <false/>
  </dict>
  <key>StandardOutPath</key>
  <string>%s</string>
  <key>StandardErrorPath</key>
  <string>%s</string>
</dict>
</plist>
`, xmlEscape(label), argsXML.String(), xmlEscape(logPath), xmlEscape(logPath))
}

// RenderSystemdUnit renders a Linux user-level systemd service unit.
func RenderSystemdUnit(spec ServiceSpec) string {
	desc := "waconnect WhatsApp MCP daemon"
	if spec.Profile != "" {
		desc += " (profile: " + spec.Profile + ")"
	}
	argv := append([]string{spec.ExePath}, serviceServeArgs(spec)...)
	quoted := make([]string, len(argv))
	for i, a := range argv {
		escaped := strings.ReplaceAll(a, `\`, `\\`)
		escaped = strings.ReplaceAll(escaped, `"`, `\"`)
		quoted[i] = `"` + escaped + `"`
	}
	return fmt.Sprintf(`[Unit]
Description=%s
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=%s
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
`, desc, strings.Join(quoted, " "))
}

// RenderWindowsStartupVBS renders a silent (no console window flash) VBScript Startup launcher.
func RenderWindowsStartupVBS(spec ServiceSpec) string {
	argv := append([]string{spec.ExePath}, serviceServeArgs(spec)...)
	parts := make([]string, len(argv))
	for i, a := range argv {
		escaped := strings.ReplaceAll(a, `"`, `""`)
		parts[i] = `""` + escaped + `""`
	}
	cmdLine := strings.Join(parts, " ")
	return fmt.Sprintf("' waconnect silent autostart launcher\r\nSet sh = CreateObject(\"WScript.Shell\")\r\nsh.Run \"%s\", 0, False\r\n", cmdLine)
}

// GetServiceStatus checks whether the OS autostart service file is installed.
func GetServiceStatus(goos, homeDir, profile string) (ServiceInfo, error) {
	if goos == "" {
		goos = runtime.GOOS
	}
	p, err := ServiceFilePath(goos, homeDir, profile)
	if err != nil {
		return ServiceInfo{Platform: goos}, err
	}
	info := ServiceInfo{
		Platform:  goos,
		Path:      p,
		Label:     ServiceLabel(goos, profile),
		Installed: fileExists(p),
	}
	return info, nil
}

// InstallService installs a user-level OS autostart entry for the given waconnect profile.
func InstallService(spec ServiceSpec) (ServiceInfo, error) {
	return InstallServiceForOS(runtime.GOOS, spec)
}

// InstallServiceForOS installs a user-level autostart entry targeting a specific OS (used by tests).
func InstallServiceForOS(goos string, spec ServiceSpec) (ServiceInfo, error) {
	if strings.TrimSpace(spec.ExePath) == "" {
		exe, err := os.Executable()
		if err != nil {
			return ServiceInfo{Platform: goos}, err
		}
		spec.ExePath = exe
	}
	p, err := ServiceFilePath(goos, spec.HomeDir, spec.Profile)
	if err != nil {
		return ServiceInfo{Platform: goos}, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return ServiceInfo{Platform: goos, Path: p}, err
	}

	var content string
	switch goos {
	case "darwin":
		content = RenderLaunchdPlist(spec)
	case "linux":
		content = RenderSystemdUnit(spec)
	case "windows":
		content = RenderWindowsStartupVBS(spec)
	default:
		return ServiceInfo{Platform: goos}, fmt.Errorf("unsupported OS %q", goos)
	}

	if err := atomicWriteFile(p, []byte(content), 0o644); err != nil {
		return ServiceInfo{Platform: goos, Path: p}, err
	}

	if !spec.SkipActivate {
		switch goos {
		case "darwin":
			uid := fmt.Sprintf("gui/%d", os.Getuid())
			_ = exec.Command("launchctl", "bootout", uid+"/"+ServiceLabel(goos, spec.Profile)).Run()
			_ = exec.Command("launchctl", "bootstrap", uid, p).Run()
		case "linux":
			_ = exec.Command("systemctl", "--user", "daemon-reload").Run()
			_ = exec.Command("systemctl", "--user", "enable", "--now", ServiceLabel(goos, spec.Profile)).Run()
		}
	}

	return ServiceInfo{
		Platform:  goos,
		Installed: true,
		Path:      p,
		Label:     ServiceLabel(goos, spec.Profile),
	}, nil
}

// UninstallService removes a user-level OS autostart entry.
func UninstallService(spec ServiceSpec) (ServiceInfo, error) {
	return UninstallServiceForOS(runtime.GOOS, spec)
}

// UninstallServiceForOS removes a user-level OS autostart entry targeting a specific OS (used by tests).
func UninstallServiceForOS(goos string, spec ServiceSpec) (ServiceInfo, error) {
	p, err := ServiceFilePath(goos, spec.HomeDir, spec.Profile)
	if err != nil {
		return ServiceInfo{Platform: goos}, err
	}
	label := ServiceLabel(goos, spec.Profile)
	if !spec.SkipActivate {
		switch goos {
		case "darwin":
			uid := fmt.Sprintf("gui/%d", os.Getuid())
			_ = exec.Command("launchctl", "bootout", uid+"/"+label).Run()
		case "linux":
			_ = exec.Command("systemctl", "--user", "disable", "--now", label).Run()
			_ = exec.Command("systemctl", "--user", "daemon-reload").Run()
		}
	}
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		return ServiceInfo{Platform: goos, Path: p, Label: label}, err
	}
	return ServiceInfo{
		Platform:  goos,
		Installed: false,
		Path:      p,
		Label:     label,
	}, nil
}
