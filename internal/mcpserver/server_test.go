package mcpserver_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	qrcode "github.com/skip2/go-qrcode"

	"github.com/airalabs-hq/waconnect/internal/config"
	"github.com/airalabs-hq/waconnect/internal/connector"
	"github.com/airalabs-hq/waconnect/internal/httpserver"
	"github.com/airalabs-hq/waconnect/internal/mcpserver"
	"github.com/airalabs-hq/waconnect/internal/policy"
	"github.com/airalabs-hq/waconnect/internal/store"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

type mockWA struct {
	mu     sync.Mutex
	paired bool
	sent   []struct{ JID, Text string }
}

func (m *mockWA) SendText(_ context.Context, chatJID, text, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent = append(m.sent, struct{ JID, Text string }{chatJID, text})
	return "mock_msg_1", nil
}

func (m *mockWA) Status() wa.StatusSnapshot {
	m.mu.Lock()
	paired := m.paired
	m.mu.Unlock()

	if paired {
		return wa.StatusSnapshot{
			State:     "connected",
			Paired:    true,
			Connected: true,
			JID:       "919999999999@s.whatsapp.net",
			Phone:     "919999999999",
			PushName:  "TestUser",
		}
	}

	var pngBytes []byte
	var ascii string
	if qr, err := qrcode.New("test-wa-qr-payload", qrcode.Medium); err == nil {
		pngBytes, _ = qr.PNG(280)
		ascii = qr.ToSmallString(false)
	}
	return wa.StatusSnapshot{
		State:   "pairing",
		Paired:  false,
		QRPNG:   pngBytes,
		QRASCII: ascii,
	}
}

func (m *mockWA) RestartPairing(context.Context) error { return nil }
func (m *mockWA) PairWithPhone(_ context.Context, phone string) (string, error) {
	if strings.TrimSpace(phone) == "" {
		return "", context.DeadlineExceeded
	}
	return "ABCD-1234", nil
}
func (m *mockWA) ResetSession(_ context.Context, _ bool) error {
	m.mu.Lock()
	m.paired = false
	m.mu.Unlock()
	return nil
}
func (m *mockWA) WaitForQR(_ context.Context, _ time.Duration) wa.StatusSnapshot {
	return m.Status()
}

func setupTestDaemon(t *testing.T, paired bool) (*httptest.Server, *store.Store, *mockWA, string) {
	t.Helper()
	dir := t.TempDir()
	cfg, err := config.Load(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	adminKey, err := cfg.LoadOrCreateAdminKey()
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(cfg.AppDBPath())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	now := time.Now().Unix()
	_ = st.UpsertMessage(ctx, store.Message{
		ChatJID: "919876543210@s.whatsapp.net", ChatName: "Rahul",
		ID: "m1", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul",
		FromMe: false, Timestamp: now - 60, MsgType: "text",
		Body: "Hey, are we still shipping the release tonight? Also bank OTP is 739104.",
	})
	_ = st.UpsertMessage(ctx, store.Message{
		ChatJID: "911111111111@s.whatsapp.net", ChatName: "Family Secret",
		ID: "m2", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Mom",
		FromMe: false, Timestamp: now - 30, MsgType: "text",
		Body: "Private family bank details",
	})
	_ = st.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true)

	mwa := &mockWA{paired: paired}
	pol := policy.New(st)

	mcpSvc := mcpserver.New(st, pol, mwa)
	hs := httpserver.New(cfg, adminKey, st, mwa, mcpSvc)
	ts := httptest.NewServer(hs.Handler())
	t.Cleanup(ts.Close)

	return ts, st, mwa, adminKey
}

func TestSecurityHardening(t *testing.T) {
	ts, _, _, _ := setupTestDaemon(t, true)

	// 1. Unauthenticated /mcp must return 401.
	resp, err := http.Post(ts.URL+"/mcp", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /mcp, got %d", resp.StatusCode)
	}

	// 2. Non-loopback Host header (DNS rebinding) must return 403.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	req.Host = "evil-rebind.example.com:18742"
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback Host header, got %d", resp.StatusCode)
	}

	// 3. Unauthenticated /api/agents must return 401.
	resp, err = http.Get(ts.URL + "/api/agents")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /api/agents, got %d", resp.StatusCode)
	}
}

func TestScopedMCPToolsAndInlineQR(t *testing.T) {
	ts, st, mwa, _ := setupTestDaemon(t, false)
	ctx := context.Background()

	_, roTok, err := st.CreateOrRotateAgent(ctx, "readonly-bot", "generic", store.AgentModeReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	_, rwTok, err := st.CreateOrRotateAgent(ctx, "cursor", "cursor", store.AgentModeReadSend)
	if err != nil {
		t.Fatal(err)
	}

	// Verify exact tool counts per scope via real Streamable HTTP MCP client.
	roTools, err := connector.VerifyMCPConnection(ctx, ts.URL+"/mcp", roTok)
	if err != nil {
		t.Fatalf("verify read_only failed: %v", err)
	}
	if len(roTools) != 7 {
		t.Fatalf("expected 7 tools for read_only agent, got %d: %v", len(roTools), roTools)
	}

	rwTools, err := connector.VerifyMCPConnection(ctx, ts.URL+"/mcp", rwTok)
	if err != nil {
		t.Fatalf("verify read_send failed: %v", err)
	}
	if len(rwTools) != 10 {
		t.Fatalf("expected 10 tools for read_send agent, got %d: %v", len(rwTools), rwTools)
	}

	// Connect official client as `cursor` (read_send).
	client := mcp.NewClient(&mcp.Implementation{Name: "test-cursor", Version: "1.0"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:             ts.URL + "/mcp",
		HTTPClient:           &http.Client{Transport: tokenTransport{token: rwTok}},
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	// 1. wa_pair when unpaired returns inline PNG ImageContent + Unicode QR TextContent.
	pairRes, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "wa_pair", Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("wa_pair QR failed: %v", err)
	}
	var gotPNG bool
	var gotASCII bool
	for _, c := range pairRes.Content {
		switch v := c.(type) {
		case *mcp.ImageContent:
			if v.MIMEType == "image/png" && bytes.HasPrefix(v.Data, []byte("\x89PNG")) {
				gotPNG = true
			}
		case *mcp.TextContent:
			if strings.Contains(v.Text, "```text") {
				gotASCII = true
			}
		}
	}
	if !gotPNG || !gotASCII {
		t.Fatalf("expected both PNG ImageContent and Unicode QR TextContent from wa_pair (gotPNG=%v gotASCII=%v)", gotPNG, gotASCII)
	}

	// 2. wa_pair with phone number returns 8-digit pairing code.
	phoneRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wa_pair",
		Arguments: map[string]any{"phone": "919876543210"},
	})
	if err != nil {
		t.Fatalf("wa_pair phone failed: %v", err)
	}
	if !strings.Contains(extractToolText(phoneRes), "ABCD-1234") {
		t.Fatalf("expected pairing code ABCD-1234, got: %s", extractToolText(phoneRes))
	}

	// Mark WhatsApp paired for remaining messaging/triage checks.
	mwa.mu.Lock()
	mwa.paired = true
	mwa.mu.Unlock()

	// 3. wa_unreplied returns Rahul (OTP scrubbed) and excludes blocked Family Secret.
	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "wa_unreplied", Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("wa_unreplied failed: %v", err)
	}
	rawJSON := extractToolText(res)
	if strings.Contains(rawJSON, "Family Secret") {
		t.Fatalf("blocked chat leaked into wa_unreplied: %s", rawJSON)
	}
	if strings.Contains(rawJSON, "739104") || !strings.Contains(rawJSON, "[REDACTED_OTP]") {
		t.Fatalf("OTP was not scrubbed in wa_unreplied: %s", rawJSON)
	}

	// 4. wa_search finds "release" via SQLite FTS5.
	searchRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wa_search",
		Arguments: map[string]any{"query": "release"},
	})
	if err != nil {
		t.Fatalf("wa_search failed: %v", err)
	}
	if !strings.Contains(extractToolText(searchRes), "Rahul") {
		t.Fatalf("expected Rahul hit from FTS5 search, got: %s", extractToolText(searchRes))
	}

	// 5. wa_firewall can list, block, and unblock chats directly in chat.
	fwBlock, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wa_firewall",
		Arguments: map[string]any{"action": "block", "chat_jid": "919876543210@s.whatsapp.net"},
	})
	if err != nil || !strings.Contains(extractToolText(fwBlock), "Rahul") {
		t.Fatalf("wa_firewall block failed: %v (%s)", err, extractToolText(fwBlock))
	}
	// Now wa_read_thread on Rahul must be denied by firewall (MCP returns IsError=true).
	blockedRead, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wa_read_thread",
		Arguments: map[string]any{"chat_jid": "919876543210@s.whatsapp.net"},
	})
	if err == nil && (blockedRead == nil || !blockedRead.IsError) {
		t.Fatalf("expected blocked chat to be denied by wa_read_thread, got: %s", extractToolText(blockedRead))
	}
	// Unblock Rahul.
	if _, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "wa_firewall",
		Arguments: map[string]any{"action": "unblock", "chat_jid": "919876543210@s.whatsapp.net"},
	}); err != nil {
		t.Fatalf("wa_firewall unblock failed: %v", err)
	}

	// 6. wa_send_message delivers text via mockWA.
	sendRes, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "wa_send_message",
		Arguments: map[string]any{
			"chat_jid": "919876543210@s.whatsapp.net",
			"body":     "Yes, shipping at 9:30pm!",
		},
	})
	if err != nil || !strings.Contains(extractToolText(sendRes), "sent") {
		t.Fatalf("wa_send_message failed: %v (%s)", err, extractToolText(sendRes))
	}
	if len(mwa.sent) != 1 || mwa.sent[0].Text != "Yes, shipping at 9:30pm!" {
		t.Fatalf("unexpected sent messages: %+v", mwa.sent)
	}

	// 7. Verify stdio proxy shim round-trips JSON-RPC initialize + tools/list cleanly.
	stdinBuf := strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1.0"}}}` + "\n" +
			`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}` + "\n",
	)
	var stdoutBuf bytes.Buffer
	if err := mcpserver.RunStdioProxy(ctx, ts.URL+"/mcp", rwTok, stdinBuf, &stdoutBuf); err != nil {
		t.Fatalf("stdio proxy failed: %v", err)
	}
	outLines := strings.Split(strings.TrimSpace(stdoutBuf.String()), "\n")
	if len(outLines) != 2 || !strings.Contains(outLines[1], "wa_pair") || !strings.Contains(outLines[1], "wa_firewall") {
		t.Fatalf("unexpected stdio proxy output: %s", stdoutBuf.String())
	}
}

type tokenTransport struct{ token string }

func (t tokenTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r2 := r.Clone(r.Context())
	r2.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(r2)
}

func extractToolText(res *mcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}
