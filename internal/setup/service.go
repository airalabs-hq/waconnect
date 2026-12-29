package setup

import (
	"bytes"
	"context"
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

// StableExecutablePath rewrites ephemeral versioned package-manager binary paths
// (Homebrew Cellar/<pkg>/<ver>/bin/<bin> and Scoop apps/<pkg>/<ver>/<bin>) to
// their stable symlink/junction paths (/opt/homebrew/bin/waconnect, /usr/local/bin/waconnect,
// scoop\apps\waconnect\current\waconnect.exe) so autostart and MCP configs survive
// `brew upgrade && brew cleanup` and `scoop update`.
func StableExecutablePath(exe string) string {
	trimmed := strings.TrimSpace(exe)
	if trimmed == "" {
		return trimmed
	}

	// Detect separator style so cross-OS tests (e.g. Windows Scoop paths on macOS) work identically.
	sep := "/"
	if strings.Contains(trimmed, `\`) {
		sep = `\`
	}

	// 1. Homebrew Cellar: <prefix>/Cellar/<formula>/<version>/bin/<binary> -> <prefix>/bin/<binary>
	if sep == "/" {
		if idx := strings.Index(trimmed, "/Cellar/"); idx > 0 {
			prefix := trimmed[:idx]
			rest := trimmed[idx+len("/Cellar/"):]
			parts := strings.Split(rest, "/")
			if len(parts) == 4 && parts[0] != "" && parts[1] != "" && parts[2] == "bin" && parts[3] != "" {
				return prefix + "/bin/" + parts[3]
			}
		}
	}

	// 2. Scoop versioned app dir: <scoopRoot>\apps\<app>\<version>\<rest...> -> <scoopRoot>\apps\<app>\current\<rest...>
	// Preserve existing shims\<bin> and apps\<app>\current\<bin> paths untouched.
	parts := strings.Split(trimmed, sep)
	for i := 0; i+4 < len(parts); i++ {
		if strings.EqualFold(parts[i], "scoop") && strings.EqualFold(parts[i+1], "apps") && parts[i+2] != "" && parts[i+3] != "" {
			if strings.EqualFold(parts[i+3], "current") {
				return trimmed
			}
			out := append([]string(nil), parts...)
			out[i+3] = "current"
			return strings.Join(out, sep)
		}
	}

	return trimmed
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

func windowsStartupDir(homeDir string) (string, error) {
	explicitHome := strings.TrimSpace(homeDir) != ""
	if !explicitHome {
		var err error
		homeDir, err = os.UserHomeDir()
		if err != nil {
			return "", err
		}
	}
	var appData string
	if !explicitHome {
		appData = strings.TrimSpace(os.Getenv("APPDATA"))
	}
	if appData == "" {
		appData = filepath.Join(homeDir, "AppData", "Roaming")
	}
	return filepath.Join(appData, "Microsoft", "Windows", "Start Menu", "Programs", "Startup"), nil
}

func legacyWindowsVBSPath(homeDir, profile string) (string, error) {
	dir, err := windowsStartupDir(homeDir)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, ServiceLabel("windows", profile)+".vbs"), nil
}

// ServiceFilePath returns the user-level autostart file location for the given OS and home dir.
func ServiceFilePath(goos, homeDir, profile string) (string, error) {
	label := ServiceLabel(goos, profile)
	switch goos {
	case "darwin":
		if strings.TrimSpace(homeDir) == "" {
			var err error
			homeDir, err = os.UserHomeDir()
			if err != nil {
				return "", err
			}
		}
		return filepath.Join(homeDir, "Library", "LaunchAgents", label+".plist"), nil
	case "linux":
		if strings.TrimSpace(homeDir) == "" {
			var err error
			homeDir, err = os.UserHomeDir()
			if err != nil {
				return "", err
			}
		}
		return filepath.Join(homeDir, ".config", "systemd", "user", label), nil
	case "windows":
		dir, err := windowsStartupDir(homeDir)
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, label+".cmd"), nil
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
	exe := StableExecutablePath(spec.ExePath)
	argv := append([]string{exe}, serviceServeArgs(spec)...)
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
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
  </dict>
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
	exe := StableExecutablePath(spec.ExePath)
	argv := append([]string{exe}, serviceServeArgs(spec)...)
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

func escapePSSingleQuotedInCmd(s string) string {
	s = strings.ReplaceAll(s, `'`, `''`)
	s = strings.ReplaceAll(s, `%`, `%%`)
	return s
}

// RenderWindowsStartupCmd renders a silent Windows Startup .cmd launcher backed by
// PowerShell (compatible with Windows 11 24H2+ where VBScript is deprecated/removed).
func RenderWindowsStartupCmd(spec ServiceSpec) string {
	exe := StableExecutablePath(spec.ExePath)
	args := serviceServeArgs(spec)
	psArgs := make([]string, len(args))
	for i, a := range args {
		esc := escapePSSingleQuotedInCmd(a)
		if a == "" || strings.ContainsAny(a, " \t") {
			psArgs[i] = fmt.Sprintf("([char]34 + '%s' + [char]34)", esc)
		} else {
			psArgs[i] = fmt.Sprintf("'%s'", esc)
		}
	}
	return fmt.Sprintf(
		"@echo off\r\nREM waconnect silent autostart launcher\r\npowershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -Command \"Start-Process -FilePath '%s' -ArgumentList @(%s) -WindowStyle Hidden\"\r\n",
		escapePSSingleQuotedInCmd(exe),
		strings.Join(psArgs, ", "),
	)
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
	installed := fileExists(p)
	if !installed && goos == "windows" {
		if legacy, lErr := legacyWindowsVBSPath(homeDir, profile); lErr == nil && fileExists(legacy) {
			p = legacy
			installed = true
		}
	}
	info := ServiceInfo{
		Platform:  goos,
		Path:      p,
		Label:     ServiceLabel(goos, profile),
		Installed: installed,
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
	spec.ExePath = StableExecutablePath(spec.ExePath)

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
		if strings.TrimSpace(spec.DataDir) != "" {
			if err := os.MkdirAll(spec.DataDir, 0o700); err != nil {
				return ServiceInfo{Platform: goos, Path: p}, err
			}
			logPath := filepath.Join(spec.DataDir, "service.log")
			if lf, lErr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); lErr == nil {
				_ = os.Chmod(logPath, 0o600)
				_ = lf.Close()
			}
		}
	case "linux":
		content = RenderSystemdUnit(spec)
	case "windows":
		content = RenderWindowsStartupCmd(spec)
	default:
		return ServiceInfo{Platform: goos}, fmt.Errorf("unsupported OS %q", goos)
	}

	if err := atomicWriteFile(p, []byte(content), 0o644); err != nil {
		return ServiceInfo{Platform: goos, Path: p}, err
	}

	// Remove deprecated .vbs launcher when migrating on Windows.
	if goos == "windows" {
		if legacy, lErr := legacyWindowsVBSPath(spec.HomeDir, spec.Profile); lErr == nil {
			_ = os.Remove(legacy)
		}
	}

	label := ServiceLabel(goos, spec.Profile)
	if !spec.SkipActivate {
		switch goos {
		case "darwin":
			uid := fmt.Sprintf("gui/%d", os.Getuid())
			_ = exec.Command("launchctl", "bootout", uid+"/"+label).Run()
			if strings.TrimSpace(spec.DataDir) != "" {
				if err := StopDaemon(context.Background(), spec.DataDir); err != nil {
					return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("stop existing daemon before launchctl bootstrap: %w", err)
				}
			}
			if out, err := exec.Command("launchctl", "bootstrap", uid, p).CombinedOutput(); err != nil {
				return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("launchctl bootstrap failed: %w (%s)", err, strings.TrimSpace(string(out)))
			}
		case "linux":
			if out, err := exec.Command("systemctl", "--user", "daemon-reload").CombinedOutput(); err != nil {
				return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("systemctl daemon-reload failed: %w (%s)", err, strings.TrimSpace(string(out)))
			}
			_ = exec.Command("systemctl", "--user", "stop", label).Run()
			if strings.TrimSpace(spec.DataDir) != "" {
				if err := StopDaemon(context.Background(), spec.DataDir); err != nil {
					return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("stop existing daemon before systemctl enable: %w", err)
				}
			}
			if out, err := exec.Command("systemctl", "--user", "enable", "--now", label).CombinedOutput(); err != nil {
				return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("systemctl enable --now failed: %w (%s)", err, strings.TrimSpace(string(out)))
			}
		case "windows":
			if strings.TrimSpace(spec.DataDir) != "" {
				if err := StopDaemon(context.Background(), spec.DataDir); err != nil {
					return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("stop existing daemon before Windows autostart activation: %w", err)
				}
			}
			if out, err := exec.Command("cmd.exe", "/C", p).CombinedOutput(); err != nil {
				return ServiceInfo{Platform: goos, Path: p, Label: label}, fmt.Errorf("start Windows autostart launcher failed: %w (%s)", err, strings.TrimSpace(string(out)))
			}
		}
	}

	return ServiceInfo{
		Platform:  goos,
		Installed: true,
		Path:      p,
		Label:     label,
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
	if goos == "windows" {
		if legacy, lErr := legacyWindowsVBSPath(spec.HomeDir, spec.Profile); lErr == nil {
			if err := os.Remove(legacy); err != nil && !os.IsNotExist(err) {
				return ServiceInfo{Platform: goos, Path: p, Label: label}, err
			}
		}
	}
	return ServiceInfo{
		Platform:  goos,
		Installed: false,
		Path:      p,
		Label:     label,
	}, nil
}
