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
	"unicode"
	"unicode/utf8"

	"github.com/airalabs-hq/waconnect/internal/db"
)

const maxTranscribeOutputBytes = 2 << 20 // 2 MiB stdout/stderr safety cap

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	if rem := l.max - l.buf.Len(); rem > 0 {
		if len(p) > rem {
			p = p[:rem]
		}
		_, _ = l.buf.Write(p)
	}
	return origLen, nil
}

func (l *limitedBuffer) String() string { return l.buf.String() }

// findWhisperCppModel locates a local ggml model file for whisper-cli / whisper-cpp.
func findWhisperCppModel() string {
	if env := strings.TrimSpace(os.Getenv("WACONNECT_WHISPER_MODEL")); env != "" {
		if info, err := os.Stat(env); err == nil && !info.IsDir() {
			return env
		}
	}
	home, _ := os.UserHomeDir()
	globs := []string{
		filepath.Join(home, ".cache", "whisper", "ggml-*.bin"),
		filepath.Join(home, ".local", "share", "whisper", "ggml-*.bin"),
		"/opt/homebrew/share/whisper-cpp/ggml-*.bin",
		"/usr/local/share/whisper-cpp/ggml-*.bin",
	}
	for _, g := range globs {
		if matches, _ := filepath.Glob(g); len(matches) > 0 {
			return matches[0]
		}
	}
	return ""
}

const maxTranscribePromptRunes = 220

// sanitizeTranscribePrompt strips leading dashes (preventing CLI flag injection into
// whisper-cli / whisper / mlx_whisper) and truncates safely on UTF-8 rune boundaries.
func sanitizeTranscribePrompt(prompt string) string {
	prompt = strings.TrimSpace(prompt)
	for strings.HasPrefix(prompt, "-") {
		prompt = strings.TrimSpace(strings.TrimLeft(prompt, "-"))
	}
	if utf8.RuneCountInString(prompt) > maxTranscribePromptRunes {
		prompt = strings.TrimSuffix(truncateRunes(prompt, maxTranscribePromptRunes), "...")
	}
	return strings.TrimSpace(prompt)
}

func isUnknownOptionError(stderr string) bool {
	low := strings.ToLower(stderr)
	for _, needle := range []string{
		"unknown option",
		"unknown argument",
		"unrecognized option",
		"unrecognized arguments",
		"unrecognized argument",
		"no such option",
		"invalid option",
		"flag provided but not defined",
		"unknown flag",
		"unexpected argument",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

// buildTranscriptionPrompt builds a compact, OTP-redacted vocabulary hint from the chat name
// and recent messages so local Whisper models spell names, acronyms, and project terms accurately.
func buildTranscriptionPrompt(ctx context.Context, database *db.DB, chatJID string) string {
	if database == nil || strings.TrimSpace(chatJID) == "" || database.IsBlocked(chatJID) {
		return ""
	}
	var terms []string
	seen := make(map[string]bool)
	addTerm := func(raw string) {
		raw = strings.TrimSpace(db.RedactOTP(raw))
		raw = strings.TrimSpace(strings.TrimLeft(raw, "-"))
		if raw == "" || strings.Contains(raw, "@") || strings.Contains(raw, "[REDACTED") {
			return
		}
		key := strings.ToLower(raw)
		if seen[key] {
			return
		}
		seen[key] = true
		terms = append(terms, raw)
	}
	if name := database.ChatName(chatJID); name != "" {
		addTerm(name)
	}
	if recent, err := database.ReadThread(ctx, chatJID, 8, 0, 0); err == nil {
		for _, m := range recent {
			if m.SenderJID != "" && database.IsExplicitlyBlocked(m.SenderJID) {
				continue
			}
			if m.SenderName != "" && m.SenderName != "Me" {
				addTerm(m.SenderName)
			}
			for _, w := range strings.Fields(db.RedactOTP(m.Body)) {
				w = strings.Trim(w, ".,!?:;\"'()[]{}<>")
				w = strings.TrimLeft(w, "-")
				rc := utf8.RuneCountInString(w)
				if rc >= 3 && rc <= 28 && !strings.HasPrefix(w, "http") && !strings.HasPrefix(w, "[") {
					r, _ := utf8.DecodeRuneInString(w)
					if unicode.IsUpper(r) || strings.ContainsAny(w, "-_") {
						addTerm(w)
					}
				}
				if len(terms) >= 24 {
					break
				}
			}
			if len(terms) >= 24 {
				break
			}
		}
	}
	if len(terms) == 0 {
		return ""
	}
	return sanitizeTranscribePrompt(strings.Join(terms, ", "))
}

// transcribeAudioLocal transcribes a downloaded local audio/voice-note/call file using either
// WACONNECT_TRANSCRIBE_CMD (with optional {file} placeholder) or locally installed
// whisper-cli / whisper-cpp / mlx_whisper / whisper, falling through if one backend fails.
// No shell interpolation is performed on audioPath.
func transcribeAudioLocal(ctx context.Context, audioPath string) (string, error) {
	return transcribeAudioLocalWithPrompt(ctx, audioPath, "")
}

func transcribeAudioLocalWithPrompt(ctx context.Context, audioPath, prompt string) (string, error) {
	tCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	prompt = sanitizeTranscribePrompt(prompt)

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
			if strings.Contains(a, "{prompt}") {
				argv[i] = strings.ReplaceAll(a, "{prompt}", prompt)
			}
		}
		if !replaced {
			argv = append(argv, audioPath)
		}
		cmd := exec.CommandContext(tCtx, argv[0], argv[1:]...)
		cmd.Env = append(os.Environ(), "WACONNECT_AUDIO_FILE="+audioPath, "WACONNECT_TRANSCRIBE_PROMPT="+prompt)
		stdout := &limitedBuffer{max: maxTranscribeOutputBytes}
		stderr := &limitedBuffer{max: maxTranscribeOutputBytes}
		cmd.Stdout = stdout
		cmd.Stderr = stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("transcribe command failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
		}
		out := strings.TrimSpace(stdout.String())
		if out == "" {
			return "", fmt.Errorf("transcribe command produced empty output")
		}
		return out, nil
	}

	var errs []string

	// 1. Check whisper-cli / whisper-cpp when a ggml model is present.
	if modelPath := findWhisperCppModel(); modelPath != "" {
		for _, bin := range []string{"whisper-cli", "whisper-cpp"} {
			path, err := exec.LookPath(bin)
			if err != nil {
				continue
			}
			baseArgs := []string{"-m", modelPath, "-nt", "-f", audioPath}
			wArgs := baseArgs
			if prompt != "" {
				wArgs = append(append([]string(nil), baseArgs...), "--prompt", prompt)
			}
			runOnce := func(args []string) (string, string, error) {
				cmd := exec.CommandContext(tCtx, path, args...)
				stdout := &limitedBuffer{max: maxTranscribeOutputBytes}
				stderr := &limitedBuffer{max: maxTranscribeOutputBytes}
				cmd.Stdout = stdout
				cmd.Stderr = stderr
				runErr := cmd.Run()
				return strings.TrimSpace(stdout.String()), strings.TrimSpace(stderr.String()), runErr
			}
			out, errTxt, runErr := runOnce(wArgs)
			if runErr != nil && prompt != "" && isUnknownOptionError(errTxt) {
				out, errTxt, runErr = runOnce(baseArgs)
			}
			if runErr != nil {
				errs = append(errs, fmt.Sprintf("%s: %v (%s)", bin, runErr, errTxt))
				continue
			}
			if out != "" {
				return out, nil
			}
			errs = append(errs, fmt.Sprintf("%s produced empty output", bin))
		}
	}

	// 2. Auto-detect local mlx_whisper / whisper CLI tools on PATH, falling through on failure.
	for _, bin := range []string{"mlx_whisper", "whisper"} {
		path, err := exec.LookPath(bin)
		if err != nil {
			continue
		}
		tmpDir, err := os.MkdirTemp("", "waconnect-tx-*")
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s temp dir: %v", bin, err))
			continue
		}
		var baseArgs, wArgs []string
		if bin == "mlx_whisper" {
			baseArgs = []string{audioPath, "--output-format", "txt", "--output-dir", tmpDir}
			wArgs = baseArgs
			if prompt != "" {
				wArgs = append(append([]string(nil), baseArgs...), "--initial-prompt", prompt)
			}
		} else {
			baseArgs = []string{audioPath, "--output_format", "txt", "--output_dir", tmpDir, "--fp16", "False"}
			wArgs = baseArgs
			if prompt != "" {
				wArgs = append(append([]string(nil), baseArgs...), "--initial_prompt", prompt)
			}
		}
		runOnce := func(args []string) (string, error) {
			cmd := exec.CommandContext(tCtx, path, args...)
			stderr := &limitedBuffer{max: maxTranscribeOutputBytes}
			cmd.Stderr = stderr
			runErr := cmd.Run()
			return strings.TrimSpace(stderr.String()), runErr
		}
		errTxt, runErr := runOnce(wArgs)
		if runErr != nil && prompt != "" && isUnknownOptionError(errTxt) {
			errTxt, runErr = runOnce(baseArgs)
		}
		if runErr != nil {
			_ = os.RemoveAll(tmpDir)
			errs = append(errs, fmt.Sprintf("%s failed: %v (%s)", bin, runErr, errTxt))
			continue
		}
		base := strings.TrimSuffix(filepath.Base(audioPath), filepath.Ext(audioPath))
		txtPath := filepath.Join(tmpDir, base+".txt")
		raw, rErr := os.ReadFile(txtPath)
		if rErr != nil {
			if matches, _ := filepath.Glob(filepath.Join(tmpDir, "*.txt")); len(matches) > 0 {
				raw, rErr = os.ReadFile(matches[0])
			}
		}
		_ = os.RemoveAll(tmpDir)
		if rErr != nil {
			errs = append(errs, fmt.Sprintf("read %s transcript: %v", bin, rErr))
			continue
		}
		if out := strings.TrimSpace(string(raw)); out != "" {
			return out, nil
		}
		errs = append(errs, fmt.Sprintf("%s produced empty transcript", bin))
	}

	if len(errs) > 0 {
		return "", fmt.Errorf("local transcription failed (%s)", strings.Join(errs, "; "))
	}
	return "", fmt.Errorf("no local transcriber found (install whisper-cli, mlx_whisper, or whisper, or set WACONNECT_TRANSCRIBE_CMD='whisper-cli -m model.bin -nt -f {file}')")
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
