package mcp_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	qrcode "github.com/skip2/go-qrcode"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

type mockWA struct {
	mu      sync.Mutex
	paired  bool
	sendErr error
	sent    []struct{ JID, Text string }
	reacted []struct{ JID, MsgID, Emoji string }
	actions []string
}

func (m *mockWA) SendText(_ context.Context, chatJID, text, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendErr != nil {
		return "", m.sendErr
	}
	m.sent = append(m.sent, struct{ JID, Text string }{chatJID, text})
	return "mock_msg_1", nil
}

func (m *mockWA) SendReaction(_ context.Context, chatJID, targetMsgID, emoji string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reacted = append(m.reacted, struct{ JID, MsgID, Emoji string }{chatJID, targetMsgID, emoji})
	return "mock_react_1", nil
}

func (m *mockWA) SendMedia(_ context.Context, chatJID, filePath, _, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "media:"+chatJID+":"+filepath.Base(filePath))
	return "mock_media_1", nil
}

func (m *mockWA) SendLocation(_ context.Context, chatJID string, lat, lon float64, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "location:"+chatJID)
	return "mock_loc_1", nil
}

func (m *mockWA) SendPoll(_ context.Context, chatJID, question string, _ []string, _ int) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "poll:"+chatJID+":"+question)
	return "mock_poll_1", nil
}

func (m *mockWA) EditMessage(_ context.Context, chatJID, msgID, newBody string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "edit:"+chatJID+":"+msgID+":"+newBody)
	return "mock_edit_1", nil
}

func (m *mockWA) RevokeMessage(_ context.Context, chatJID, msgID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "revoke:"+chatJID+":"+msgID)
	return "mock_revoke_1", nil
}

func (m *mockWA) DownloadMedia(_ context.Context, msg db.Message, destDir string) (string, []byte, error) {
	_ = os.MkdirAll(destDir, 0o700)
	png := []byte("\x89PNG\r\n\x1a\nmockpngdata")
	p := filepath.Join(destDir, "downloaded_"+msg.ID+".png")
	_ = os.WriteFile(p, png, 0o600)
	return p, png, nil
}

func (m *mockWA) ManageChat(_ context.Context, req wa.ManageChatReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_chat:"+req.Action)
	return "ok:" + req.Action, nil
}

func (m *mockWA) ManageGroup(_ context.Context, req wa.ManageGroupReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_group:"+req.Action)
	return "ok:" + req.Action, nil
}

func (m *mockWA) Status() wa.StatusSnapshot {
	m.mu.Lock()
	paired := m.paired
	m.mu.Unlock()
	if paired {
		return wa.StatusSnapshot{
			State: "connected", Paired: true, Connected: true,
			JID: "919999999999@s.whatsapp.net", Phone: "919999999999", PushName: "TestUser",
		}
	}
	var png []byte
	var ascii string
	if qr, err := qrcode.New("test-wa-qr-payload", qrcode.Medium); err == nil {
		png, _ = qr.PNG(280)
		ascii = qr.ToSmallString(false)
	}
	return wa.StatusSnapshot{State: "pairing", Paired: false, QRPNG: png, QRASCII: ascii}
}

func (m *mockWA) RestartPairing(context.Context) error { return nil }
func (m *mockWA) PairWithPhone(_ context.Context, phone string) (string, error) {
	return "ABCD-1234", nil
}
func (m *mockWA) ResetSession(_ context.Context, _ bool) error {
	m.mu.Lock()
	m.paired = false
	m.mu.Unlock()
	return nil
}
func (m *mockWA) WaitForQR(_ context.Context, _ time.Duration) wa.StatusSnapshot { return m.Status() }

func setupTestServer(t *testing.T, paired bool) (*httptest.Server, *db.DB, *mockWA, mcp.Tokens) {
	t.Helper()
	d, err := db.Open(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	ctx := context.Background()
	now := time.Now().Unix()
	_ = d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "919876543210@s.whatsapp.net", Phone: "919876543210", FullName: "Rahul Sharma"},
			{JID: "919111222333@s.whatsapp.net", Phone: "919111222333", FullName: "Rahul Verma"},
		},
		Messages: []db.Message{
			{
				ChatJID: "919876543210@s.whatsapp.net", ChatName: "Rahul Sharma",
				ID: "m0", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
				Timestamp: now - 120, MsgType: "text", Body: "Checking CI pipeline status",
			},
			{
				ChatJID: "919876543210@s.whatsapp.net", ChatName: "Rahul Sharma",
				ID: "m1", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
				Timestamp: now - 60, MsgType: "text",
				Body: "Hey, are we still shipping the release tonight? Also bank OTP is 739104.",
			},
			{
				ChatJID: "919111222333@s.whatsapp.net", ChatName: "Rahul Verma",
				ID: "v1", SenderJID: "919111222333@s.whatsapp.net", SenderName: "Rahul Verma",
				Timestamp: now - 45, MsgType: "text", Body: "Ping",
			},
			{
				ChatJID: "911111111111@s.whatsapp.net", ChatName: "Family Secret",
				ID: "m2", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Mom",
				Timestamp: now - 30, MsgType: "text", Body: "Private family bank details",
			},
		},
	})
	_ = d.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true)

	mwa := &mockWA{paired: paired}
	tokens := mcp.Tokens{Full: "wac_full_test_token_123", ReadOnly: "wac_ro_test_token_123"}
	svc := mcp.New(d, mwa, tokens, t.TempDir())
	ts := httptest.NewServer(svc.Handler())
	t.Cleanup(ts.Close)
	return ts, d, mwa, tokens
}

func TestSecurityHardening(t *testing.T) {
	ts, _, _, _ := setupTestServer(t, true)

	resp, err := http.Post(ts.URL+"/mcp", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /mcp, got %d", resp.StatusCode)
	}

	for _, host := range []string{"evil-rebind.example.com:18742", "[::1].evil.com:18742", "127.0.0.1.evil.com:18742"} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
		req.Host = host
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 for non-loopback Host %q, got %d", host, resp.StatusCode)
		}
	}
	for _, host := range []string{"127.0.0.1:18742", "localhost:18742", "[::1]:18742"} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
		req.Host = host
		resp, err = http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for loopback Host %q, got %d", host, resp.StatusCode)
		}
	}
}

func TestZeroHopToolsInlineQRFirewallAndStdio(t *testing.T) {
	ts, d, mwa, tokens := setupTestServer(t, false)
	ctx := context.Background()

	// 1. Scoped tool counts (read_only=4, full=8), compact tools/list (<4500B), and native whatsapp://status resource.
	roTools, err := mcp.ListTools(ctx, ts.URL+"/mcp", tokens.ReadOnly)
	if err != nil || len(roTools) != 4 {
		t.Fatalf("expected 4 tools for read_only, got %d (err=%v): %v", len(roTools), err, roTools)
	}
	fullTools, err := mcp.ListTools(ctx, ts.URL+"/mcp", tokens.Full)
	if err != nil || len(fullTools) != 8 {
		t.Fatalf("expected 8 tools for full, got %d (err=%v): %v", len(fullTools), err, fullTools)
	}
	statusRes, err := mcp.ReadResource(ctx, ts.URL+"/mcp", tokens.Full, "whatsapp://status")
	if err != nil || !strings.Contains(statusRes, `"state"`) {
		t.Fatalf("expected whatsapp://status JSON, got %q (err=%v)", statusRes, err)
	}

	// 2. wa_pair returns inline PNG ImageContent + Unicode QR TextContent.
	pairRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_pair", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	var gotPNG, gotASCII bool
	for _, c := range pairRes.Content {
		switch v := c.(type) {
		case *sdkmcp.ImageContent:
			if v.MIMEType == "image/png" && bytes.HasPrefix(v.Data, []byte("\x89PNG")) {
				gotPNG = true
			}
		case *sdkmcp.TextContent:
			if strings.Contains(v.Text, "```text") {
				gotASCII = true
			}
		}
	}
	if !gotPNG || !gotASCII {
		t.Fatalf("expected PNG and ASCII QR (gotPNG=%v gotASCII=%v)", gotPNG, gotASCII)
	}

	// 3. wa_pair with phone returns 8-digit pairing code.
	phoneRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_pair", map[string]any{"phone": "919876543210"})
	if err != nil || !strings.Contains(extractText(phoneRes), "ABCD-1234") {
		t.Fatalf("expected ABCD-1234, got %s (err=%v)", extractText(phoneRes), err)
	}

	mwa.mu.Lock()
	mwa.paired = true
	mwa.mu.Unlock()

	// 4. wa_brief returns compact text status + unreplied direct chats (no structuredContent, OTP scrubbed, Family Secret hidden).
	briefRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_brief", map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if briefRes.StructuredContent != nil {
		t.Fatalf("expected nil StructuredContent for token efficiency, got %+v", briefRes.StructuredContent)
	}
	briefTxt := extractText(briefRes)
	if strings.Contains(briefTxt, "Family Secret") || strings.Contains(briefTxt, "739104") || !strings.Contains(briefTxt, "[REDACTED_OTP]") {
		t.Fatalf("wa_brief firewall/OTP failed: %s", briefTxt)
	}

	// 5. wa_chat resolves "Rahul Sharma" directly in 1 call (no JID lookup step needed!).
	chatRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "Rahul Sharma"})
	if err != nil {
		t.Fatal(err)
	}
	chatTxt := extractText(chatRes)
	if !strings.Contains(chatTxt, "Checking CI pipeline status") || strings.Contains(chatTxt, "739104") {
		t.Fatalf("wa_chat failed: %s", chatTxt)
	}

	// 6. wa_search finds release with prev: context inline when context_messages=1.
	searchRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_search", map[string]any{
		"query": "release", "after": "24h", "context_messages": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	searchTxt := extractText(searchRes)
	if !strings.Contains(searchTxt, "prev:") || !strings.Contains(searchTxt, "Checking CI pipeline status") {
		t.Fatalf("wa_search context missing: %s", searchTxt)
	}

	// 7. wa_send refuses ambiguous "Rahul" and returns candidates without sending.
	ambigRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul", "body": "Hello!",
	})
	if err != nil || !strings.Contains(extractText(ambigRes), "Ambiguous") || len(mwa.sent) != 0 {
		t.Fatalf("expected ambiguous refusal without send, got err=%v sent=%d body=%s", err, len(mwa.sent), extractText(ambigRes))
	}

	// 8. Failed sends must NOT consume rate-limit quota; successful sends enforce 2s rate-limit.
	mwa.mu.Lock()
	mwa.sendErr = errors.New("temporary disconnect")
	mwa.mu.Unlock()
	failRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "Will fail first",
	})
	if err == nil && (failRes == nil || !failRes.IsError) {
		t.Fatalf("expected failed send error, got: %s", extractText(failRes))
	}
	mwa.mu.Lock()
	mwa.sendErr = nil
	mwa.mu.Unlock()

	sendRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "Yes, shipping at 9:30pm!",
	})
	if err != nil || !strings.Contains(extractText(sendRes), "Sent to") || len(mwa.sent) != 1 {
		t.Fatalf("wa_send failed after prior failed send: err=%v (%s)", err, extractText(sendRes))
	}
	rateRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "Second immediate message",
	})
	if err == nil && (rateRes == nil || !rateRes.IsError || !strings.Contains(extractText(rateRes), "rate limited")) {
		t.Fatalf("expected 2s rate limit error, got: %s", extractText(rateRes))
	}

	ts2, _, mwa2, tok2 := setupTestServer(t, true)
	reactRes, err := mcp.CallTool(ctx, ts2.URL+"/mcp", tok2.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "reply_to_id": "m1", "react_emoji": "👍",
	})
	if err != nil || !strings.Contains(extractText(reactRes), "Reacted 👍") || len(mwa2.reacted) != 1 {
		t.Fatalf("wa_send react failed: err=%v (%s)", err, extractText(reactRes))
	}

	// 8b. Unreact via react_emoji="remove", invalid coordinates, and partial location fail cleanly without consuming quota.
	ts3, _, mwa3, tok3 := setupTestServer(t, true)
	badLoc, err := mcp.CallTool(ctx, ts3.URL+"/mcp", tok3.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "latitude": 120.0, "longitude": 77.5,
	})
	if err != nil || badLoc == nil || !badLoc.IsError || !strings.Contains(extractText(badLoc), "Invalid coordinates") {
		t.Fatalf("expected invalid coordinate error, got err=%v res=%+v", err, badLoc)
	}
	unreactRes, err := mcp.CallTool(ctx, ts3.URL+"/mcp", tok3.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "reply_to_id": "m1", "react_emoji": "remove",
	})
	if err != nil || unreactRes.IsError || !strings.Contains(extractText(unreactRes), "Removed reaction") || len(mwa3.reacted) != 1 || mwa3.reacted[0].Emoji != "" {
		t.Fatalf("expected unreact to send empty emoji, got err=%v body=%s reacted=%+v", err, extractText(unreactRes), mwa3.reacted)
	}

	// 9. wa_firewall blocks by name via MCP, refuses MCP unblock (CLI-only), and respects CLI/DB unblock immediately.
	if _, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_firewall", map[string]any{"action": "block", "chat": "Rahul Sharma"}); err != nil {
		t.Fatal(err)
	}
	blkChat, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "919876543210@s.whatsapp.net"})
	if err == nil && (blkChat == nil || !blkChat.IsError) {
		t.Fatalf("expected blocked read to fail, got: %s", extractText(blkChat))
	}
	unblkRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_firewall", map[string]any{"action": "unblock", "chat": "Rahul Sharma"})
	if err != nil || unblkRes == nil || !unblkRes.IsError || !strings.Contains(extractText(unblkRes), "CLI-only") {
		t.Fatalf("expected wa_firewall unblock via MCP to be refused as CLI-only, got err=%v res=%+v", err, unblkRes)
	}
	if err := d.SetChatBlocked(ctx, "919876543210@s.whatsapp.net", false); err != nil {
		t.Fatal(err)
	}
	unblkChat, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "919876543210@s.whatsapp.net"})
	if err != nil || unblkChat.IsError || !strings.Contains(extractText(unblkChat), "Checking CI pipeline status") {
		t.Fatalf("expected unblocked chat to be readable again, got err=%v body=%s", err, extractText(unblkChat))
	}

	// 10. Stdio proxy round-trip with automatic 401 token refresh AND compact tools/list check.
	stdinBuf := strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1.0"}}}` + "\n" +
			`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}` + "\n",
	)
	var stdoutBuf bytes.Buffer
	ep := func() string { return ts.URL + "/mcp" }
	refresh := func() string { return tokens.Full }
	if err := mcp.RunStdioProxy(ctx, ep, nil, refresh, "stale_bad_token", stdinBuf, &stdoutBuf); err != nil {
		t.Fatalf("stdio proxy failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdoutBuf.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[1], "wa_brief") || !strings.Contains(lines[1], "wa_chat") {
		t.Fatalf("unexpected stdio output: %s", stdoutBuf.String())
	}
	if len(lines[1]) >= 4500 {
		t.Fatalf("expected compact 8-tool tools/list < 4500B, got %dB:\n%s", len(lines[1]), lines[1])
	}
}

func extractText(res *sdkmcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdkmcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}
