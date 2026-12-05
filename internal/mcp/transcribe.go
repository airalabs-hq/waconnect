package mcp

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// transcribeAudioLocal transcribes a downloaded local audio/voice-note file using either
// WACONNECT_TRANSCRIBE_CMD (with optional {file} placeholder) or locally installed whisper / mlx_whisper.
// No shell interpolation is performed on audioPath.
func transcribeAudioLocal(ctx context.Context, audioPath string) (string, error) {
	tCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	if custom := strings.TrimSpace(os.Getenv("WACONNECT_TRANSCRIBE_CMD")); custom != "" {
		argv := splitCmdArgs(custom)
		if len(argv) == 0 {
			return "", fmt.Errorf("WACONNECT_TRANSCRIBE_CMD is empty")
		}
		replaced := false
		for i, a := range argv {
			if strings.Contains(a, "{file}") {
				argv[i] = strings.ReplaceAll(a, "{file}", audioPath)
				replaced = true
			}
		}
		if !replaced {
			argv = append(argv, audioPath)
		}
		cmd := exec.CommandContext(tCtx, argv[0], argv[1:]...)
		cmd.Env = append(os.Environ(), "WACONNECT_AUDIO_FILE="+audioPath)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("transcribe command failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
		}
		out := strings.TrimSpace(stdout.String())
		if out == "" {
			return "", fmt.Errorf("transcribe command produced empty output")
		}
		return out, nil
	}

	// Auto-detect local whisper / mlx_whisper CLI tools on PATH.
	for _, bin := range []string{"mlx_whisper", "whisper"} {
		path, err := exec.LookPath(bin)
		if err != nil {
			continue
		}
		tmpDir, err := os.MkdirTemp("", "waconnect-tx-*")
		if err != nil {
			return "", err
		}
		defer func() { _ = os.RemoveAll(tmpDir) }()

		var cmd *exec.Cmd
		if bin == "mlx_whisper" {
			cmd = exec.CommandContext(tCtx, path, audioPath, "--output-format", "txt", "--output-dir", tmpDir)
		} else {
			cmd = exec.CommandContext(tCtx, path, audioPath, "--output_format", "txt", "--output_dir", tmpDir, "--fp16", "False")
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("%s failed: %w (%s)", bin, err, strings.TrimSpace(stderr.String()))
		}
		base := strings.TrimSuffix(filepath.Base(audioPath), filepath.Ext(audioPath))
		txtPath := filepath.Join(tmpDir, base+".txt")
		raw, err := os.ReadFile(txtPath)
		if err != nil {
			// Fallback: pick first .txt produced in tmpDir.
			if matches, _ := filepath.Glob(filepath.Join(tmpDir, "*.txt")); len(matches) > 0 {
				raw, err = os.ReadFile(matches[0])
			}
		}
		if err != nil {
			return "", fmt.Errorf("read %s transcript: %w", bin, err)
		}
		if out := strings.TrimSpace(string(raw)); out != "" {
			return out, nil
		}
		return "", fmt.Errorf("%s produced empty transcript", bin)
	}

	return "", fmt.Errorf("no local transcriber found (install whisper or mlx_whisper, or set WACONNECT_TRANSCRIBE_CMD='whisper-cli -m model.bin -nt -f {file}')")
}

// splitCmdArgs splits a command template respecting single and double quotes without invoking a shell.
func splitCmdArgs(s string) []string {
	var args []string
	var cur strings.Builder
	var quote rune
	inTok := false
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inTok = true
		case r == ' ' || r == '\t':
			if inTok {
				args = append(args, cur.String())
				cur.Reset()
				inTok = false
			}
		default:
			cur.WriteRune(r)
			inTok = true
		}
	}
	if inTok {
		args = append(args, cur.String())
	}
	return args
}
