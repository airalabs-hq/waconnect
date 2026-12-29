package mcp

import (
	"bytes"
	"compress/zlib"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func writeTempPDF(t *testing.T, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "doc.pdf")
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func zlibCompress(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestExtractPDFTextPureGoRawZlibOctalBitStreamAndUTF8(t *testing.T) {
	// 1. Raw stream + octal escapes + nested parens + line continuation + false /BitStream & /bitstream & streaming keywords.
	var rawPDF bytes.Buffer
	rawPDF.WriteString("%PDF-1.4\n")
	rawPDF.WriteString("1 0 obj << /Type /Catalog /BitStream 1 /bitstream 2 /Note (streaming text) >> endobj\n")
	rawPDF.WriteString("2 0 obj << /Length 120 >>\nstream\n")
	rawPDF.WriteString("BT /F1 12 Tf (Invoice \\050#42\\051 \\101\\102\\103 Caf\\351 line\\\njoined) Tj ET\n")
	rawPDF.WriteString("endstream\nendobj\n")

	// 2. Zlib FlateDecode stream with CRLF after `stream`.
	compressed := zlibCompress(t, []byte("BT /F1 12 Tf [(Total ) -20 (Rs 1500)] TJ ET"))
	rawPDF.WriteString("3 0 obj << /Filter /FlateDecode >>\nstream\r\n")
	rawPDF.Write(compressed)
	rawPDF.WriteString("\nendstream\nendobj\n%%EOF\n")

	got := extractPDFTextPureGo(writeTempPDF(t, rawPDF.Bytes()))
	for _, want := range []string{"Invoice (#42) ABC Café linejoined", "Total Rs 1500"} {
		if !strings.Contains(got, want) {
			t.Fatalf("extractPDFTextPureGo missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "streaming text") {
		t.Fatalf("false stream keyword inside /BitStream or literal matched unexpectedly:\n%s", got)
	}

	// 3. Multi-byte UTF-8 truncation beyond maxPDFTextChars must never split a UTF-8 rune.
	// Use 3-byte Devanagari/Japanese runes so byte slicing at maxPDFTextChars would break UTF-8.
	repeated := strings.Repeat("日本語テスト", 3000) // 18,000 runes (54,000 bytes)
	var utf8PDF bytes.Buffer
	utf8PDF.WriteString("%PDF-1.7\n1 0 obj << >>\nstream\nBT (")
	utf8PDF.WriteString(repeated)
	utf8PDF.WriteString(") Tj ET\nendstream\nendobj\n%%EOF\n")

	trunc := extractPDFTextPureGo(writeTempPDF(t, utf8PDF.Bytes()))
	if !utf8.ValidString(trunc) {
		t.Fatalf("expected valid UTF-8 after truncation, got invalid UTF-8 (len=%d bytes)", len(trunc))
	}
	if rc := utf8.RuneCountInString(trunc); rc > maxPDFTextChars+3 {
		t.Fatalf("expected <= %d runes after truncation, got %d", maxPDFTextChars+3, rc)
	}
	if rc := utf8.RuneCountInString(trunc); rc < maxPDFTextChars-10 {
		t.Fatalf("unexpectedly short truncated text: got %d runes", rc)
	}
}

func TestBuildTranscriptionPromptSanitizationUTF8AndGroupFiltering(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	now := time.Now().Unix()
	groupJID := "120363888001@g.us"
	aliceJID := "919800000001@s.whatsapp.net"
	blockedJID := "919800000002@s.whatsapp.net"

	// Put firewall into strict allowlist mode with ONLY the group allowlisted, and blockedJID explicitly blocked.
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: groupJID, Name: "--Project-Alpha", IsGroup: true, LastMessageAt: now},
		},
		Messages: []db.Message{
			{
				ChatJID: groupJID, ID: "p1", SenderJID: aliceJID, SenderName: "--Alice",
				Timestamp: now - 30, MsgType: "text",
				Body: "--model=evil --flag-inject Kubernetes deployment OTP 889900 " + strings.Repeat("नमस्ते", 60),
			},
			{
				ChatJID: groupJID, ID: "p2", SenderJID: blockedJID, SenderName: "SecretBlockedSender",
				Timestamp: now - 10, MsgType: "text",
				Body: "TopSecretProjectX should never enter prompt",
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChatAllowed(ctx, groupJID, true); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChatBlocked(ctx, blockedJID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SetFirewallMode(ctx, db.FirewallModeAllowlist); err != nil {
		t.Fatal(err)
	}

	prompt := buildTranscriptionPrompt(ctx, d, groupJID)
	if prompt == "" {
		t.Fatal("expected non-empty prompt for allowlisted group with unblocked sender")
	}
	if strings.HasPrefix(prompt, "-") {
		t.Fatalf("prompt must not start with '-' (CLI flag injection): %q", prompt)
	}
	if strings.Contains(prompt, "889900") {
		t.Fatalf("prompt leaked OTP digits: %q", prompt)
	}
	if strings.Contains(prompt, "SecretBlockedSender") || strings.Contains(prompt, "TopSecretProjectX") {
		t.Fatalf("prompt leaked explicitly blocked group sender: %q", prompt)
	}
	if !strings.Contains(prompt, "Project-Alpha") || !strings.Contains(prompt, "Kubernetes") {
		t.Fatalf("expected sanitized terms in prompt, got: %q", prompt)
	}
	if !utf8.ValidString(prompt) || utf8.RuneCountInString(prompt) > maxTranscribePromptRunes {
		t.Fatalf("expected valid UTF-8 prompt <= %d runes, got %d runes valid=%v: %q",
			maxTranscribePromptRunes, utf8.RuneCountInString(prompt), utf8.ValidString(prompt), prompt)
	}

	// Direct sanitization of multi-byte UTF-8 prompt starting with dashes.
	longUTF8 := "---" + strings.Repeat("あいうえお", 80) // 400 multi-byte runes
	san := sanitizeTranscribePrompt(longUTF8)
	if strings.HasPrefix(san, "-") || !utf8.ValidString(san) || utf8.RuneCountInString(san) > maxTranscribePromptRunes {
		t.Fatalf("sanitizeTranscribePrompt failed: valid=%v runes=%d val=%q",
			utf8.ValidString(san), utf8.RuneCountInString(san), san)
	}
}

func TestWhisperFallbackWithoutPromptFlagOnUnknownOption(t *testing.T) {
	tmpDir := t.TempDir()
	modelFile := filepath.Join(tmpDir, "ggml-tiny.bin")
	if err := os.WriteFile(modelFile, []byte("mock-model"), 0o600); err != nil {
		t.Fatal(err)
	}
	audioFile := filepath.Join(tmpDir, "note.ogg")
	if err := os.WriteFile(audioFile, []byte("mock-audio"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Fake whisper-cli that fails with "unknown option: --prompt" when --prompt is passed,
	// and succeeds when retried without --prompt.
	if runtime.GOOS == "windows" {
		fakeBin := filepath.Join(tmpDir, "whisper-cli.cmd")
		script := "@echo off\r\necho %* | findstr /C:\"--prompt\" >nul\r\nif %errorlevel%==0 (\r\n  echo error: unknown option: --prompt 1>&2\r\n  exit /b 2\r\n)\r\necho Fallback transcript without prompt flag\r\n"
		if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	} else {
		fakeBin := filepath.Join(tmpDir, "whisper-cli")
		script := `#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "--prompt" ]; then
    echo "error: unknown option: --prompt" >&2
    exit 2
  fi
done
echo "Fallback transcript without prompt flag"
`
		if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("WACONNECT_TRANSCRIBE_CMD", "")
	t.Setenv("WACONNECT_WHISPER_MODEL", modelFile)
	t.Setenv("PATH", tmpDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	got, err := transcribeAudioLocalWithPrompt(context.Background(), audioFile, "AiRA, Kubernetes")
	if err != nil {
		t.Fatalf("expected whisper-cli retry without --prompt to succeed, got err=%v", err)
	}
	if got != "Fallback transcript without prompt flag" {
		t.Fatalf("unexpected fallback transcript: %q", got)
	}
}
