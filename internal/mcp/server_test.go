package mcp_test

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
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
	mu                 sync.Mutex
	paired             bool
	sendErr            error
	sent               []struct{ JID, Text string }
	reacted            []struct{ JID, MsgID, Emoji string }
	actions            []string
	manageReqs         []wa.ManageChatReq
	channelReqs        []wa.ManageChannelReq
	evSubs             map[chan wa.LiveEvent]struct{}
	deviceName         string
	devicePlat         string
	restartCnt         int
	downloadData       []byte
	downloadExt        string
	downloadStatusData []byte
	downloadStatusExt  string
	statusOverride     *wa.StatusSnapshot
}

func (m *mockWA) SetDeviceIdentity(name, platform string) {
	m.mu.Lock()
	m.deviceName = name
	m.devicePlat = platform
	m.mu.Unlock()
}

func (m *mockWA) SubscribeEvents() (<-chan wa.LiveEvent, func()) {
	ch := make(chan wa.LiveEvent, 32)
	m.mu.Lock()
	if m.evSubs == nil {
		m.evSubs = make(map[chan wa.LiveEvent]struct{})
	}
	m.evSubs[ch] = struct{}{}
	m.mu.Unlock()
	return ch, func() {
		m.mu.Lock()
		delete(m.evSubs, ch)
		m.mu.Unlock()
	}
}

func (m *mockWA) EmitEvent(ev wa.LiveEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for ch := range m.evSubs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *mockWA) SendText(_ context.Context, chatJID, text, _ string, mentions []string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendErr != nil {
		return "", m.sendErr
	}
	m.sent = append(m.sent, struct{ JID, Text string }{chatJID, text})
	if len(mentions) > 0 {
		m.actions = append(m.actions, "mentions:"+chatJID+":"+strings.Join(mentions, ","))
	}
	return "mock_msg_1", nil
}

func (m *mockWA) SendReaction(_ context.Context, chatJID, targetMsgID, emoji string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reacted = append(m.reacted, struct{ JID, MsgID, Emoji string }{chatJID, targetMsgID, emoji})
	return "mock_react_1", nil
}

func (m *mockWA) SendMedia(_ context.Context, chatJID, filePath, _, mediaType, _ string, viewOnce bool, mentions []string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tag := "media:" + chatJID + ":" + filepath.Base(filePath)
	if mediaType != "" {
		tag += ":" + mediaType
	}
	if viewOnce {
		tag += ":view_once"
	}
	if len(mentions) > 0 {
		tag += ":mentions=" + strings.Join(mentions, ",")
	}
	m.actions = append(m.actions, tag)
	return "mock_media_1", nil
}

func (m *mockWA) SendButtonReply(_ context.Context, chatJID, replyToID, buttonID, buttonText string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "button_reply:"+chatJID+":"+replyToID+":"+buttonID+":"+buttonText)
	return "mock_btn_1", nil
}

func (m *mockWA) SendLocation(_ context.Context, chatJID string, lat, lon float64, _, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "location:"+chatJID)
	return "mock_loc_1", nil
}

func (m *mockWA) SendContact(_ context.Context, chatJID, name, phone, org, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "contact:"+chatJID+":"+name+":"+phone+":"+org)
	return "mock_contact_1", nil
}

func (m *mockWA) SendPoll(_ context.Context, chatJID, question string, _ []string, _ int) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "poll:"+chatJID+":"+question)
	return "mock_poll_1", nil
}

func (m *mockWA) VotePoll(_ context.Context, chatJID, pollMsgID string, options []string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "vote:"+chatJID+":"+pollMsgID+":"+strings.Join(options, ","))
	return "mock_vote_1", nil
}

func (m *mockWA) ForwardMessage(_ context.Context, fromChatJID, msgID, toChatJID, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "forward:"+fromChatJID+":"+msgID+"->"+toChatJID)
	return "mock_fwd_1", nil
}

func (m *mockWA) EditMessage(_ context.Context, chatJID, msgID, newBody string, _ []string) (string, error) {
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
	if len(m.downloadData) > 0 {
		ext := m.downloadExt
		if ext == "" {
			ext = ".bin"
		}
		p := filepath.Join(destDir, "downloaded_"+msg.ID+ext)
		_ = os.WriteFile(p, m.downloadData, 0o600)
		return p, m.downloadData, nil
	}
	png := []byte("\x89PNG\r\n\x1a\nmockpngdata")
	p := filepath.Join(destDir, "downloaded_"+msg.ID+".png")
	_ = os.WriteFile(p, png, 0o600)
	return p, png, nil
}

func (m *mockWA) ManageChat(_ context.Context, req wa.ManageChatReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_chat:"+req.Action)
	m.manageReqs = append(m.manageReqs, req)
	return "ok:" + req.Action, nil
}

func (m *mockWA) ManageGroup(_ context.Context, req wa.ManageGroupReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_group:"+req.Action)
	return "ok:" + req.Action, nil
}

func (m *mockWA) ManageChannel(_ context.Context, req wa.ManageChannelReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_channel:"+req.Action+":"+req.ChannelJID)
	m.channelReqs = append(m.channelReqs, req)
	return "ok:" + req.Action, nil
}

func (m *mockWA) ManageCall(_ context.Context, req wa.CallReq) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "manage_call:"+req.Action+":"+req.ChatJID)
	return "ok:call:" + req.Action, nil
}

func (m *mockWA) PostStatus(_ context.Context, text, filePath, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "post_status:"+text+":"+filepath.Base(filePath))
	return "mock_status_1", nil
}

func (m *mockWA) DownloadStatusMedia(_ context.Context, st db.StatusUpdate, destDir string) (string, []byte, error) {
	_ = os.MkdirAll(destDir, 0o700)
	if len(m.downloadStatusData) > 0 {
		ext := m.downloadStatusExt
		if ext == "" {
			ext = ".bin"
		}
		p := filepath.Join(destDir, "status_"+st.ID+ext)
		_ = os.WriteFile(p, m.downloadStatusData, 0o600)
		return p, m.downloadStatusData, nil
	}
	png := []byte("\x89PNG\r\n\x1a\nmockstatuspng")
	p := filepath.Join(destDir, "status_"+st.ID+".png")
	_ = os.WriteFile(p, png, 0o600)
	return p, png, nil
}

func (m *mockWA) DeleteStatus(_ context.Context, statusID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "delete_status:"+statusID)
	return "mock_rev_" + statusID, nil
}

func (m *mockWA) GetStatusPrivacy(_ context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "status_privacy")
	return "WhatsApp Status privacy: contacts [active]", nil
}

func (m *mockWA) SendEvent(_ context.Context, chatJID, name, _, startSpec, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "event:"+chatJID+":"+name+":"+startSpec)
	return "mock_event_1", nil
}

func (m *mockWA) RespondEvent(_ context.Context, chatJID, eventMsgID, response string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "event_rsvp:"+chatJID+":"+eventMsgID+":"+response)
	return "mock_rsvp_1", nil
}

func (m *mockWA) FetchOlderHistory(_ context.Context, chatJID string, count int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.actions = append(m.actions, "backfill:"+chatJID)
	return 12, nil
}

func (m *mockWA) Status() wa.StatusSnapshot {
	m.mu.Lock()
	override := m.statusOverride
	paired := m.paired
	m.mu.Unlock()
	if override != nil {
		return *override
	}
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

func (m *mockWA) RestartPairing(context.Context) error {
	m.mu.Lock()
	m.restartCnt++
	m.mu.Unlock()
	return nil
}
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

	// 1. Scoped tool counts (read_only=4, full=9), compact tools/list (<8400B), and native whatsapp://status resource.
	roTools, err := mcp.ListTools(ctx, ts.URL+"/mcp", tokens.ReadOnly)
	if err != nil || len(roTools) != 4 {
		t.Fatalf("expected 4 tools for read_only, got %d (err=%v): %v", len(roTools), err, roTools)
	}
	fullTools, err := mcp.ListTools(ctx, ts.URL+"/mcp", tokens.Full)
	if err != nil || len(fullTools) != 9 {
		t.Fatalf("expected 9 tools for full, got %d (err=%v): %v", len(fullTools), err, fullTools)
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
	if len(lines[1]) >= 28000 {
		t.Fatalf("expected compact 9-tool tools/list < 28000B, got %dB:\n%s", len(lines[1]), lines[1])
	}
}

func TestRichMessageActionsAndPollTallies(t *testing.T) {
	ctx := context.Background()

	// 1. Contact card send + missing phone validation
	ts1, _, mwa1, tok1 := setupTestServer(t, true)
	badCt, err := mcp.CallTool(ctx, ts1.URL+"/mcp", tok1.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "contact_name": "Ananya",
	})
	if err != nil || badCt == nil || !badCt.IsError {
		t.Fatalf("expected contact validation error, got err=%v res=%+v", err, badCt)
	}
	ctRes, err := mcp.CallTool(ctx, ts1.URL+"/mcp", tok1.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "contact_name": "Ananya", "contact_phone": "+919800011122", "contact_org": "AiRA",
	})
	if err != nil || ctRes.IsError || !strings.Contains(extractText(ctRes), `Sent contact "Ananya"`) {
		t.Fatalf("contact send failed: err=%v body=%s", err, extractText(ctRes))
	}
	if len(mwa1.actions) != 1 || !strings.Contains(mwa1.actions[0], "contact:919876543210@s.whatsapp.net:Ananya:+919800011122:AiRA") {
		t.Fatalf("unexpected mock actions: %+v", mwa1.actions)
	}

	// 2. View-once media & sticker sends
	ts2, _, mwa2, tok2 := setupTestServer(t, true)
	voRes, err := mcp.CallTool(ctx, ts2.URL+"/mcp", tok2.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "file_path": "/tmp/photo.jpg", "media_type": "image", "view_once": true,
	})
	if err != nil || voRes.IsError || !strings.Contains(extractText(voRes), "[view-once]") {
		t.Fatalf("view-once send failed: err=%v body=%s", err, extractText(voRes))
	}
	if len(mwa2.actions) != 1 || !strings.HasSuffix(mwa2.actions[0], ":image:view_once") {
		t.Fatalf("unexpected view-once action: %+v", mwa2.actions)
	}

	ts3, _, mwa3, tok3 := setupTestServer(t, true)
	stRes, err := mcp.CallTool(ctx, ts3.URL+"/mcp", tok3.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "file_path": "/tmp/wave.webp", "media_type": "sticker",
	})
	if err != nil || stRes.IsError || len(mwa3.actions) != 1 || !strings.HasSuffix(mwa3.actions[0], ":sticker") {
		t.Fatalf("sticker send failed: err=%v body=%s actions=%+v", err, extractText(stRes), mwa3.actions)
	}

	// 3. Forward message + privacy firewall enforcement on source chat
	ts4, d4, mwa4, tok4 := setupTestServer(t, true)
	if err := d4.SetChatBlocked(ctx, "919876543210@s.whatsapp.net", true); err != nil {
		t.Fatal(err)
	}
	blkFwdName, err := mcp.CallTool(ctx, ts4.URL+"/mcp", tok4.Full, "wa_send", map[string]any{
		"chat": "Rahul Verma", "forward_from_chat": "Rahul Sharma", "forward_message_id": "m1",
	})
	if err != nil || blkFwdName == nil || !blkFwdName.IsError {
		t.Fatalf("expected refusal forwarding by name from blocked chat, got err=%v body=%s", err, extractText(blkFwdName))
	}
	blkFwdJID, err := mcp.CallTool(ctx, ts4.URL+"/mcp", tok4.Full, "wa_send", map[string]any{
		"chat": "Rahul Verma", "forward_from_chat": "919876543210@s.whatsapp.net", "forward_message_id": "m1",
	})
	if err != nil || blkFwdJID == nil || !blkFwdJID.IsError || !strings.Contains(extractText(blkFwdJID), "privacy firewall") {
		t.Fatalf("expected firewall refusal forwarding by JID from blocked chat, got err=%v body=%s", err, extractText(blkFwdJID))
	}
	_ = d4.SetChatBlocked(ctx, "919876543210@s.whatsapp.net", false)
	fwdRes, err := mcp.CallTool(ctx, ts4.URL+"/mcp", tok4.Full, "wa_send", map[string]any{
		"chat": "Rahul Verma", "forward_from_chat": "Rahul Sharma", "forward_message_id": "m1",
	})
	if err != nil || fwdRes.IsError || len(mwa4.actions) != 1 || mwa4.actions[0] != "forward:919876543210@s.whatsapp.net:m1->919111222333@s.whatsapp.net" {
		t.Fatalf("forward failed: err=%v body=%s actions=%+v", err, extractText(fwdRes), mwa4.actions)
	}

	// 4. Poll voting + live vote tallies rendered inside wa_chat
	ts5, d5, mwa5, tok5 := setupTestServer(t, true)
	now := time.Now().Unix()
	_ = d5.UpsertBatch(ctx, db.Batch{
		Messages: []db.Message{{
			ChatJID: "919876543210@s.whatsapp.net", ID: "poll_42",
			SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
			Timestamp: now, MsgType: "poll", Body: "[Poll: Dinner? (Pizza / Sushi / Tacos)]",
		}},
		Polls: []db.Poll{{
			ChatJID: "919876543210@s.whatsapp.net", MsgID: "poll_42",
			Question: "Dinner?", Options: []string{"Pizza", "Sushi", "Tacos"}, MaxChoices: 1,
		}},
		PollVotes: []db.PollVote{
			{ChatJID: "919876543210@s.whatsapp.net", PollMsgID: "poll_42", VoterJID: "919999999999@s.whatsapp.net", VoterName: "Me", Selected: []string{"Pizza"}, UpdatedAt: now},
			{ChatJID: "919876543210@s.whatsapp.net", PollMsgID: "poll_42", VoterJID: "919876543210@s.whatsapp.net", Selected: []string{"Pizza"}, UpdatedAt: now + 1},
		},
	})
	chatRes, err := mcp.CallTool(ctx, ts5.URL+"/mcp", tok5.Full, "wa_chat", map[string]any{"chat": "Rahul Sharma"})
	if err != nil || chatRes.IsError {
		t.Fatalf("wa_chat failed: err=%v body=%s", err, extractText(chatRes))
	}
	chatTxt := extractText(chatRes)
	if !strings.Contains(chatTxt, "Pizza: 2 [Me, Rahul Sharma]") || !strings.Contains(chatTxt, "Sushi: 0") {
		t.Fatalf("expected live poll tallies in wa_chat output, got:\n%s", chatTxt)
	}

	voteRes, err := mcp.CallTool(ctx, ts5.URL+"/mcp", tok5.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "poll_message_id": "poll_42", "vote_options": []string{"Sushi"},
	})
	if err != nil || voteRes.IsError || len(mwa5.actions) != 1 || mwa5.actions[0] != "vote:919876543210@s.whatsapp.net:poll_42:Sushi" {
		t.Fatalf("poll vote failed: err=%v body=%s actions=%+v", err, extractText(voteRes), mwa5.actions)
	}
}

func TestExtendedGroupCommunityAccountAndCalls(t *testing.T) {
	ctx := context.Background()
	ts, d, mwa, tok := setupTestServer(t, true)
	now := time.Now().Unix()

	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: "120363001@g.us", Name: "Engineering Community", IsGroup: true, LastMessageAt: now},
			{JID: "120363002@g.us", Name: "Backend Team", IsGroup: true, LastMessageAt: now - 5},
			{JID: "120363003@g.us", Name: "Secret Subgroup", IsGroup: true, LastMessageAt: now - 10},
		},
		Messages: []db.Message{{
			ChatJID: "919876543210@s.whatsapp.net", ID: "call_C99",
			SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
			Timestamp: now - 30, MsgType: "call", Body: "[Missed voice call (call_id:C99)]",
		}},
	})
	_ = d.SetChatBlocked(ctx, "120363003@g.us", true)

	// 1. Chat-less actions: group_preview_invite, group_join, blocklist, set_about, call_reject
	for _, tc := range []map[string]any{
		{"action": "group_preview_invite", "invite_link": "https://chat.whatsapp.com/ABC123"},
		{"action": "group_join", "invite_link": "https://chat.whatsapp.com/ABC123"},
		{"action": "blocklist"},
		{"action": "set_about", "text": "Shipping waconnect"},
		{"action": "call_reject", "call_id": "C99"},
	} {
		res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_manage", tc)
		if err != nil || res.IsError {
			t.Fatalf("action %v failed: err=%v body=%s", tc["action"], err, extractText(res))
		}
	}

	// 2. Group admin settings + join requests + raw phone unblock_contact
	for _, tc := range []map[string]any{
		{"action": "group_announce", "chat": "Backend Team", "enabled": true},
		{"action": "group_locked", "chat": "Backend Team", "enabled": true},
		{"action": "group_approval", "chat": "Backend Team", "enabled": true},
		{"action": "group_photo", "chat": "Backend Team", "file_path": "/tmp/avatar.jpg"},
		{"action": "group_requests", "chat": "Backend Team"},
		{"action": "group_approve", "chat": "Backend Team", "participants": []string{"Rahul Sharma"}},
		{"action": "community_subgroups", "chat": "Engineering Community"},
		{"action": "community_link", "chat": "Engineering Community", "subgroup": "Backend Team"},
		{"action": "unblock_contact", "chat": "919000112233@s.whatsapp.net"},
	} {
		res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_manage", tc)
		if err != nil || res.IsError {
			t.Fatalf("action %v failed: err=%v body=%s", tc["action"], err, extractText(res))
		}
	}

	// 3. Community link must refuse firewall-blocked subgroup
	blkSub, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_manage", map[string]any{
		"action": "community_link", "chat": "Engineering Community", "subgroup": "120363003@g.us",
	})
	if err != nil || blkSub == nil || !blkSub.IsError || !strings.Contains(extractText(blkSub), "privacy firewall") {
		t.Fatalf("expected firewall refusal for blocked subgroup, got err=%v body=%s", err, extractText(blkSub))
	}

	// 4. wa_search(msg_type="call") returns logged call history
	callSearch, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_search", map[string]any{"msg_type": "call"})
	if err != nil || callSearch.IsError || !strings.Contains(extractText(callSearch), "Missed voice call") {
		t.Fatalf("expected call search hit, got err=%v body=%s", err, extractText(callSearch))
	}
	if len(mwa.actions) < 14 {
		t.Fatalf("expected at least 14 recorded mock actions, got %d: %+v", len(mwa.actions), mwa.actions)
	}
}

func TestChannelsAndStatuses(t *testing.T) {
	t.Setenv("WACONNECT_SEND_DELAY_MS", "0")
	ctx := context.Background()
	ts, d, mwa, tok := setupTestServer(t, true)
	now := time.Now().Unix()

	_ = d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st_1", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
		Timestamp: now - 120, MsgType: "text", Body: "Building local AI tools",
	})

	// 1. status_list + status_post via wa_manage + wa_send(chat="status@broadcast")
	stList, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_manage", map[string]any{"action": "status_list"})
	if err != nil || stList.IsError || !strings.Contains(extractText(stList), "Building local AI tools") {
		t.Fatalf("status_list failed: err=%v body=%s", err, extractText(stList))
	}
	stPost, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.Full, "wa_manage", map[string]any{
		"action": "status_post", "text": "Hello Status",
	})
	if err != nil || stPost.IsError || !strings.Contains(extractText(stPost), "Posted WhatsApp Status") {
		t.Fatalf("status_post failed: err=%v body=%s", err, extractText(stPost))
	}

	// 2. Channels via wa_manage + convenience wa_send(chat="<id>@newsletter")
	ts2, _, mwa2, tok2 := setupTestServer(t, true)
	for _, tc := range []map[string]any{
		{"action": "channel_list"},
		{"action": "channel_preview", "invite_link": "https://whatsapp.com/channel/0029Va12345"},
		{"action": "channel_follow", "invite_link": "https://whatsapp.com/channel/0029Va12345"},
		{"action": "channel_messages", "chat": "120363999@newsletter", "limit": 5},
		{"action": "channel_react", "chat": "120363999@newsletter", "server_id": 42, "emoji": "🔥"},
		{"action": "channel_create", "name": "AiRA Updates", "description": "Releases"},
		{"action": "channel_post", "chat": "120363999@newsletter", "text": "v0.7 is out!"},
	} {
		res, err := mcp.CallTool(ctx, ts2.URL+"/mcp", tok2.Full, "wa_manage", tc)
		if err != nil || res.IsError {
			t.Fatalf("channel action %v failed: err=%v body=%s", tc["action"], err, extractText(res))
		}
	}
	nlSend, err := mcp.CallTool(ctx, ts2.URL+"/mcp", tok2.Full, "wa_send", map[string]any{
		"chat": "120363999@newsletter", "body": "Direct send to channel",
	})
	if err != nil || nlSend.IsError {
		t.Fatalf("wa_send @newsletter failed: err=%v body=%s", err, extractText(nlSend))
	}
	if len(mwa.actions) == 0 || len(mwa2.actions) < 8 {
		t.Fatalf("unexpected channel/status mock actions: %+v / %+v", mwa.actions, mwa2.actions)
	}

	// 3. On-demand history backfill via wa_chat(fetch_older=true)
	bfRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.ReadOnly, "wa_chat", map[string]any{
		"chat": "Rahul Sharma", "fetch_older": true,
	})
	if err != nil || bfRes.IsError || !strings.Contains(extractText(bfRes), "+12 older messages") {
		t.Fatalf("wa_chat fetch_older failed: err=%v body=%s", err, extractText(bfRes))
	}
}

func TestScheduledMessagesSSEAndWebhook(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := db.Open(t.TempDir() + "/rt.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	_ = d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "919876543210@s.whatsapp.net", Phone: "919876543210", FullName: "Rahul Sharma"},
			{JID: "919111222333@s.whatsapp.net", Phone: "919111222333", FullName: "Blocked User"},
		},
	})
	_ = d.SetChatBlocked(ctx, "919111222333@s.whatsapp.net", true)

	mwa := &mockWA{paired: true}
	tokens := mcp.Tokens{Full: "wac_rt_full", ReadOnly: "wac_rt_ro"}
	svc := mcp.New(d, mwa, tokens, t.TempDir())
	ts := httptest.NewServer(svc.Handler())
	defer ts.Close()

	// 1. Schedule a message via wa_send(send_at), list it, cancel it, then test due dispatch.
	schRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "Standup starts now!", "send_at": "30m",
	})
	if err != nil || schRes.IsError || !strings.Contains(extractText(schRes), "Scheduled message sched_") {
		t.Fatalf("wa_send schedule failed: err=%v body=%s", err, extractText(schRes))
	}
	listRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{"action": "schedule_list"})
	if err != nil || listRes.IsError || !strings.Contains(extractText(listRes), "Standup starts now!") {
		t.Fatalf("schedule_list failed: err=%v body=%s", err, extractText(listRes))
	}
	// Extract schedule ID and dispatch via ProcessDueSchedules at now+31m
	dispatched := svc.ProcessDueSchedules(ctx, time.Now().Add(31*time.Minute))
	if dispatched != 1 || len(mwa.sent) != 1 || mwa.sent[0].Text != "Standup starts now!" {
		t.Fatalf("expected 1 dispatched scheduled message, got dispatched=%d sent=%+v", dispatched, mwa.sent)
	}

	// 2. SSE /events stream enforces auth, redacts OTP, and drops blocked chats
	noAuthResp, err := http.Get(ts.URL + "/events")
	if err != nil || noAuthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /events without auth, got err=%v status=%v", err, noAuthResp)
	}
	_ = noAuthResp.Body.Close()

	sseCtx, sseCancel := context.WithTimeout(ctx, 3*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/events", nil)
	sseReq.Header.Set("Authorization", "Bearer "+tokens.ReadOnly)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil || sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE /events failed: err=%v resp=%v", err, sseResp)
	}
	defer sseResp.Body.Close()
	sc := bufio.NewScanner(sseResp.Body)
	// Read initial ready event
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "data: ") {
			break
		}
	}

	// 3. HMAC-signed webhook receives live event with derived key + anti-replay headers
	whGot := make(chan struct{ body, sig, ev, ts, delivery string }, 2)
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		whGot <- struct{ body, sig, ev, ts, delivery string }{
			string(raw),
			r.Header.Get("X-WAConnect-Signature"),
			r.Header.Get("X-WAConnect-Event"),
			r.Header.Get("X-WAConnect-Timestamp"),
			r.Header.Get("X-WAConnect-Delivery"),
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()
	svc.StartBackgroundWorkers(ctx, whSrv.URL)
	time.Sleep(40 * time.Millisecond)

	// Emit blocked event (must be skipped) then allowed event with OTP (must be redacted)
	mwa.EmitEvent(wa.LiveEvent{Type: "message", ChatJID: "919111222333@s.whatsapp.net", Body: "secret blocked", Timestamp: time.Now().Unix()})
	mwa.EmitEvent(wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", Body: "Your OTP is 774411", Timestamp: time.Now().Unix()})

	var sseData string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data: ") {
			sseData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if !strings.Contains(sseData, "[REDACTED_OTP]") || strings.Contains(sseData, "774411") || strings.Contains(sseData, "secret blocked") {
		t.Fatalf("unexpected SSE event payload: %s", sseData)
	}

	select {
	case got := <-whGot:
		if got.ts == "" || got.delivery == "" {
			t.Fatalf("expected X-WAConnect-Timestamp and X-WAConnect-Delivery headers, got ts=%q delivery=%q", got.ts, got.delivery)
		}
		derived := sha256.Sum256([]byte("waconnect-webhook-v1:" + tokens.Full))
		mac := hmac.New(sha256.New, derived[:])
		_, _ = mac.Write([]byte(got.ts + "." + got.delivery + "." + got.body))
		wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		if got.sig != wantSig || got.ev != "message" {
			t.Fatalf("webhook signature/event mismatch: got sig=%s ev=%s wantSig=%s", got.sig, got.ev, wantSig)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for webhook delivery")
	}
}

func TestVoiceNoteLocalTranscriptionAndFTS5Indexing(t *testing.T) {
	ctx := context.Background()
	ts, d, _, tok := setupTestServer(t, true)
	now := time.Now().Unix()

	_ = d.UpsertMessage(ctx, db.Message{
		ChatJID: "919876543210@s.whatsapp.net", ID: "vn_1",
		SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
		Timestamp: now - 5, MsgType: "voice_note", Body: "[voice_note, 6s]", MediaMime: "audio/ogg",
	})

	// Configure a deterministic zero-dependency command hook via WACONNECT_TRANSCRIBE_CMD.
	t.Setenv("WACONNECT_TRANSCRIBE_CMD", "printf 'Design review moved to 4pm, OTP is 987654 (%s)' {file}")
	res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.ReadOnly, "wa_media", map[string]any{
		"chat": "Rahul Sharma", "message_id": "vn_1", "transcribe": true,
	})
	if err != nil || res.IsError {
		t.Fatalf("wa_media transcribe failed: err=%v body=%s", err, extractText(res))
	}
	txt := extractText(res)
	if !strings.Contains(txt, "Design review moved to 4pm") || !strings.Contains(txt, "[REDACTED_OTP]") || strings.Contains(txt, "987654") {
		t.Fatalf("expected redacted transcript, got:\n%s", txt)
	}

	// Verify transcript was persisted and indexed in FTS5 so wa_search finds the voice note by spoken words!
	searchRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tok.ReadOnly, "wa_search", map[string]any{
		"query": "Design review", "msg_type": "voice_note",
	})
	if err != nil || searchRes.IsError || !strings.Contains(extractText(searchRes), "vn_1") {
		t.Fatalf("expected FTS5 search hit on transcribed voice note, got err=%v body=%s", err, extractText(searchRes))
	}
}

func TestPrivacyPhotoMarkPlayedViewOnceAndAutoReply(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	now := time.Now().Unix()
	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: "919876543210@s.whatsapp.net", Name: "Rahul Sharma", Phone: "919876543210", LastMessageAt: now},
			{JID: "919111222333@s.whatsapp.net", Name: "Blocked Contact", Phone: "919111222333", LastMessageAt: now},
			{JID: "120363000001@g.us", Name: "Product Team", IsGroup: true, LastMessageAt: now},
		},
		Messages: []db.Message{
			{
				ChatJID: "919876543210@s.whatsapp.net", ID: "vo_1",
				SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
				Timestamp: now - 5, MsgType: "image", Body: "[view-once image]", MediaMime: "image/jpeg",
			},
		},
	})
	_ = d.SetChatBlocked(ctx, "919111222333@s.whatsapp.net", true)

	mwa := &mockWA{paired: true}
	tokens := mcp.Tokens{Full: "full-ar-tok", ReadOnly: "ro-ar-tok"}
	svc := mcp.New(d, mwa, tokens, t.TempDir())
	ts := httptest.NewServer(svc.Handler())
	t.Cleanup(ts.Close)

	// 1. privacy_get, privacy_set, set_profile_photo, mark_played
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{"privacy_get", map[string]any{"action": "privacy_get"}},
		{"privacy_set", map[string]any{"action": "privacy_set", "name": "last_seen", "text": "contacts"}},
		{"set_profile_photo", map[string]any{"action": "set_profile_photo", "file_path": "/tmp/avatar.png"}},
		{"mark_played", map[string]any{"action": "mark_played", "chat": "Rahul Sharma", "message_id": "vo_1"}},
	} {
		res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", tc.args)
		if err != nil || res.IsError {
			t.Fatalf("%s failed: err=%v body=%s", tc.name, err, extractText(res))
		}
	}

	// 2. Incoming view-once image download reports [view-once] tag clearly
	dlRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_media", map[string]any{
		"chat": "Rahul Sharma", "message_id": "vo_1",
	})
	if err != nil || dlRes.IsError || !strings.Contains(extractText(dlRes), "[view-once]") {
		t.Fatalf("expected [view-once] tag on view-once download, got err=%v body=%s", err, extractText(dlRes))
	}

	// 3. Auto-reply rules CRUD + safe firing (loop guard, DM-only guard, firewall guard, cooldown guard)
	addRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "autoreply_add", "name": "OOO", "description": "urgent", "text": "In a meeting, back soon", "duration": "60s",
	})
	if err != nil || addRes.IsError {
		t.Fatalf("autoreply_add failed: err=%v body=%s", err, extractText(addRes))
	}
	listRes, _ := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{"action": "autoreply_list"})
	if !strings.Contains(extractText(listRes), "OOO") || !strings.Contains(extractText(listRes), "urgent") {
		t.Fatalf("expected rule in autoreply_list, got:\n%s", extractText(listRes))
	}

	t0 := time.Now()
	// Self-message -> MUST NOT fire
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", FromMe: true, Body: "urgent"}, t0) {
		t.Fatal("auto-reply must never fire on FromMe=true")
	}
	// Group chat on DM-only rule -> MUST NOT fire
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "120363000001@g.us", Body: "urgent"}, t0) {
		t.Fatal("DM-only auto-reply must not fire in group chat")
	}
	// Blocked chat -> MUST NOT fire
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919111222333@s.whatsapp.net", Body: "urgent"}, t0) {
		t.Fatal("auto-reply must not fire for firewall-blocked chat")
	}
	// Non-matching DM -> MUST NOT fire
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", Body: "hello"}, t0) {
		t.Fatal("auto-reply must not fire when keyword does not match")
	}
	// Matching DM -> FIRES once
	if !svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", MessageID: "in_1", Body: "URGENT help"}, t0) {
		t.Fatal("expected auto-reply to fire on matching DM")
	}
	// Immediate second message within 60s cooldown -> MUST NOT fire
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", MessageID: "in_2", Body: "urgent again"}, t0.Add(10*time.Second)) {
		t.Fatal("auto-reply must respect per-chat cooldown")
	}
	// After cooldown & rate-limit (including up to +25% anti-ban jitter) -> FIRES again
	time.Sleep(2600 * time.Millisecond)
	if !svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", MessageID: "in_3", Body: "still urgent"}, t0.Add(65*time.Second)) {
		t.Fatal("expected auto-reply to fire again after cooldown")
	}

	// Toggle disable + delete via wa_manage
	rules, _ := d.ListAutoReplyRules(ctx, false)
	if len(rules) != 1 {
		t.Fatalf("expected 1 rule, got %d", len(rules))
	}
	ruleID := rules[0].ID
	togRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "autoreply_toggle", "message_id": ruleID, "enabled": false,
	})
	if err != nil || togRes.IsError {
		t.Fatalf("autoreply_toggle failed: err=%v body=%s", err, extractText(togRes))
	}
	if svc.ProcessAutoReplyEvent(ctx, wa.LiveEvent{Type: "message", ChatJID: "919876543210@s.whatsapp.net", MessageID: "in_4", Body: "urgent"}, t0.Add(180*time.Second)) {
		t.Fatal("disabled auto-reply rule must not fire")
	}
	delRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "autoreply_delete", "message_id": ruleID,
	})
	if err != nil || delRes.IsError {
		t.Fatalf("autoreply_delete failed: err=%v body=%s", err, extractText(delRes))
	}
}

func TestHealthzDataDirAndStdioMultiProfileRecovery(t *testing.T) {
	ctx := context.Background()

	// Create two isolated MCP servers representing two separate profiles.
	dirA := t.TempDir()
	dbA, err := db.Open(filepath.Join(dirA, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbA.Close() })
	tokA := mcp.Tokens{Full: "wac_profile_a_full_token_123456", ReadOnly: "wac_profile_a_ro_token_12345678"}
	tsA := httptest.NewServer(mcp.New(dbA, &mockWA{paired: true}, tokA, dirA).Handler())
	t.Cleanup(tsA.Close)

	dirB := t.TempDir()
	dbB, err := db.Open(filepath.Join(dirB, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dbB.Close() })
	tokB := mcp.Tokens{Full: "wac_profile_b_full_token_123456", ReadOnly: "wac_profile_b_ro_token_12345678"}
	tsB := httptest.NewServer(mcp.New(dbB, &mockWA{paired: true}, tokB, dirB).Handler())
	t.Cleanup(tsB.Close)

	// 1. /healthz reports data_dir so callers can verify daemon ownership across profiles.
	resp, err := http.Get(tsA.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var hz map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&hz); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if hz["data_dir"] != filepath.Clean(dirA) {
		t.Fatalf("expected /healthz data_dir=%q, got %#v", filepath.Clean(dirA), hz["data_dir"])
	}

	reqLine := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}` + "\n"

	// 2. When resolveEndpoint returns "" (profile daemon stopped, no daemon.json),
	// RunStdioProxy calls ensureDaemon before issuing the HTTP request.
	ensuredEmpty := 0
	var outEmpty bytes.Buffer
	if err := mcp.RunStdioProxy(ctx,
		func() string { return "" },
		func() (string, error) {
			ensuredEmpty++
			return tsB.URL + "/mcp", nil
		},
		nil, tokB.Full, strings.NewReader(reqLine), &outEmpty,
	); err != nil {
		t.Fatalf("stdio empty-endpoint recovery failed: %v", err)
	}
	if ensuredEmpty != 1 || !strings.Contains(outEmpty.String(), "wa_brief") {
		t.Fatalf("expected ensureDaemon called once with tools/list result, count=%d out=%s", ensuredEmpty, outEmpty.String())
	}

	// 3. When stale daemon.json resolves to profile A's port (HTTP 401 for profile B's token),
	// RunStdioProxy falls back to ensureDaemon and succeeds against profile B's real endpoint.
	ensuredMismatch := 0
	var outMismatch bytes.Buffer
	if err := mcp.RunStdioProxy(ctx,
		func() string { return tsA.URL + "/mcp" },
		func() (string, error) {
			ensuredMismatch++
			return tsB.URL + "/mcp", nil
		},
		func() string { return tokB.Full },
		tokB.Full, strings.NewReader(reqLine), &outMismatch,
	); err != nil {
		t.Fatalf("stdio cross-profile 401 recovery failed: %v", err)
	}
	if ensuredMismatch != 1 || !strings.Contains(outMismatch.String(), "wa_brief") {
		t.Fatalf("expected ensureDaemon recovery on cross-profile 401, count=%d out=%s", ensuredMismatch, outMismatch.String())
	}
}

func TestV9BrowseFiltersMentionsButtonsBatchAndRateLimitQuota(t *testing.T) {
	t.Setenv("WACONNECT_SEND_DELAY_MS", "0")
	t.Setenv("WACONNECT_MAX_SENDS_PER_HOUR", "20")
	ts, d, mwa, tokens := setupTestServer(t, true)
	ctx := context.Background()
	now := time.Now().Unix()

	if err := d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "917777000001@s.whatsapp.net", Phone: "917777000001", BusinessName: "Swiggy Offers"},
		},
		Chats: []db.Chat{
			{JID: "917777000001@s.whatsapp.net", Name: "Swiggy Offers", Phone: "917777000001", UnreadCount: 2, LastMessageAt: 0},
			{JID: "917777000002@s.whatsapp.net", Name: "Archived Promo", Phone: "917777000002", Archived: true, MutedUntil: -1, LastMessageAt: now - 30},
		},
		Messages: []db.Message{
			{ChatJID: "919876543210@s.whatsapp.net", ID: "m_star", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma", Timestamp: now - 5, MsgType: "template", Body: "Offer [Button: Stop promotions (id:stop_1)]", Starred: true},
			{ChatJID: "919876543210@s.whatsapp.net", ID: "m_sent_read", SenderJID: "me", FromMe: true, Timestamp: now - 2, MsgType: "text", Body: "Sounds good", ReceiptStatus: "read"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. wa_chat unread_only & business_only & archived & pagination
	unrRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"unread_only": true})
	if err != nil || unrRes.IsError || !strings.Contains(extractText(unrRes), "Swiggy Offers") {
		t.Fatalf("unread_only failed: err=%v body=%s", err, extractText(unrRes))
	}
	bizRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"business_only": true})
	if err != nil || bizRes.IsError || !strings.Contains(extractText(bizRes), "Swiggy Offers") {
		t.Fatalf("business_only failed: err=%v body=%s", err, extractText(bizRes))
	}
	archRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"archived": true, "muted_only": true})
	if err != nil || archRes.IsError || !strings.Contains(extractText(archRes), "Archived Promo") {
		t.Fatalf("archived+muted_only failed: err=%v body=%s", err, extractText(archRes))
	}

	// 2. Star indicator (★) and delivery/read receipt indicator ([read]) in wa_chat
	threadRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "Rahul Sharma", "limit": 10})
	threadTxt := extractText(threadRes)
	if err != nil || !strings.Contains(threadTxt, "★") || !strings.Contains(threadTxt, "[read]") {
		t.Fatalf("expected star and [read] indicators in thread, got:\n%s", threadTxt)
	}

	// 3. wa_search starred_only, from_me, msg_type="template"
	starRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_search", map[string]any{"starred_only": true, "msg_type": "template"})
	if err != nil || starRes.IsError || !strings.Contains(extractText(starRes), "Stop promotions") {
		t.Fatalf("starred_only template search failed: err=%v body=%s", err, extractText(starRes))
	}
	meRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_search", map[string]any{"from_me": true, "query": "Sounds good"})
	if err != nil || meRes.IsError || !strings.Contains(extractText(meRes), "Sounds good") {
		t.Fatalf("from_me search failed: err=%v body=%s", err, extractText(meRes))
	}

	// 4. wa_send with @mentions and interactive button click (back-to-back works with WACONNECT_SEND_DELAY_MS=0!)
	mentRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "Hi @Rahul", "mentions": []string{"Rahul Sharma"},
	})
	if err != nil || mentRes.IsError {
		t.Fatalf("mentions send failed: err=%v body=%s", err, extractText(mentRes))
	}
	btnRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "reply_to_id": "m_star", "button_id": "stop_1", "button_text": "Stop promotions",
	})
	if err != nil || btnRes.IsError || !strings.Contains(extractText(btnRes), `Clicked button "Stop promotions"`) {
		t.Fatalf("button reply failed: err=%v body=%s", err, extractText(btnRes))
	}
	joinedActions := strings.Join(mwa.actions, "\n")
	if !strings.Contains(joinedActions, "mentions:919876543210@s.whatsapp.net:919876543210@s.whatsapp.net") ||
		!strings.Contains(joinedActions, "button_reply:919876543210@s.whatsapp.net:m_star:stop_1:Stop promotions") {
		t.Fatalf("expected mentions + button_reply actions, got:\n%s", joinedActions)
	}

	// 5. whatsapp://status includes live rate_limit quota (2 used / 20 limit / 18 remaining)
	statusRaw, err := mcp.ReadResource(ctx, ts.URL+"/mcp", tokens.Full, "whatsapp://status")
	if err != nil || !strings.Contains(statusRaw, `"used":2`) || !strings.Contains(statusRaw, `"limit":20`) || !strings.Contains(statusRaw, `"remaining":18`) {
		t.Fatalf("expected rate_limit quota in whatsapp://status, got: %s (err=%v)", statusRaw, err)
	}

	// 6. wa_manage new actions + batch chats[] respecting firewall
	for _, tc := range []struct {
		action string
		args   map[string]any
		want   string
	}{
		{"delete_chat", map[string]any{"action": "delete_chat", "chat": "Swiggy Offers"}, "ok:delete_chat"},
		{"clear_chat", map[string]any{"action": "clear_chat", "chat": "Archived Promo"}, "ok:clear_chat"},
		{"business_profile", map[string]any{"action": "business_profile", "chat": "917777000001@s.whatsapp.net"}, "ok:business_profile"},
		{"presence", map[string]any{"action": "presence", "chat": "Rahul Sharma"}, "ok:presence"},
		{"set_push_name", map[string]any{"action": "set_push_name", "name": "Anand"}, "ok:set_push_name"},
	} {
		r, e := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", tc.args)
		if e != nil || r.IsError || !strings.Contains(extractText(r), tc.want) {
			t.Fatalf("wa_manage(%s) failed: err=%v isErr=%v body=%s", tc.action, e, r != nil && r.IsError, extractText(r))
		}
	}

	batchRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "mark_read",
		"chats":  []string{"Rahul Sharma", "911111111111@s.whatsapp.net"}, // second is firewall-blocked!
	})
	batchTxt := extractText(batchRes)
	if err != nil || batchRes.IsError || !strings.Contains(batchTxt, "1 ok, 1 errors") || !strings.Contains(batchTxt, "privacy firewall") {
		t.Fatalf("batch wa_manage failed: err=%v body=%s", err, batchTxt)
	}
}

func TestV10ReactionsEventsLabelsStatusDownloadAndExportFilters(t *testing.T) {
	t.Setenv("WACONNECT_SEND_DELAY_MS", "0")
	t.Setenv("WACONNECT_MAX_SENDS_PER_HOUR", "30")
	ts, d, mwa, tokens := setupTestServer(t, true)
	ctx := context.Background()
	now := time.Now().Unix()

	// Seed reactions, labels, a Business Template image message, a community, and two Statuses (one from blocked chat).
	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: "120363777@g.us", Name: "Design Community", IsGroup: true, LastMessageAt: now - 5},
		},
		Messages: []db.Message{
			{
				ChatJID: "919876543210@s.whatsapp.net", ID: "m_tpl_img",
				SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
				Timestamp: now - 3, MsgType: "template", Body: "Promo banner",
				MediaMime: "image/jpeg", Starred: true,
			},
		},
	})
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: "919876543210@s.whatsapp.net", TargetMsgID: "m1", SenderJID: "u1@s.whatsapp.net", Emoji: "👍", Timestamp: now})
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: "919876543210@s.whatsapp.net", TargetMsgID: "m1", SenderJID: "u2@s.whatsapp.net", Emoji: "👍", Timestamp: now})
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: "919876543210@s.whatsapp.net", TargetMsgID: "m1", SenderJID: "u3@s.whatsapp.net", Emoji: "❤️", Timestamp: now})

	_ = d.UpsertLabel(ctx, db.Label{ID: "lbl_vip", Name: "VIP", Color: 4})
	_ = d.SetLabelAssociation(ctx, "lbl_vip", "919876543210@s.whatsapp.net", "", true)

	_ = d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st_img_ok", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
		Timestamp: now - 10, MsgType: "image", MediaMime: "image/png", MediaCaption: "Launch day!",
	})
	_ = d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st_img_blk", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Blocked User",
		Timestamp: now - 8, MsgType: "image", MediaMime: "image/png",
	})

	// 1. wa_chat renders inline reaction tallies {👍×2, ❤️} and filters by label + exports starred by label.
	readRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{"chat": "Rahul Sharma", "limit": 10})
	if err != nil || readRes.IsError || !strings.Contains(extractText(readRes), "{👍×2, ❤️}") {
		t.Fatalf("expected inline reaction tallies in wa_chat, got err=%v body=%s", err, extractText(readRes))
	}
	lblRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{"label": "VIP"})
	if err != nil || lblRes.IsError || !strings.Contains(extractText(lblRes), "Rahul Sharma") || strings.Contains(extractText(lblRes), "Rahul Verma") {
		t.Fatalf("wa_chat(label=VIP) failed: err=%v body=%s", err, extractText(lblRes))
	}
	expRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{
		"label": "VIP", "starred_only": true, "msg_type": "template", "export_format": "csv",
	})
	if err != nil || expRes.IsError || !strings.Contains(extractText(expRes), "Exported 1 messages") {
		t.Fatalf("wa_chat filtered export failed: err=%v body=%s", err, extractText(expRes))
	}

	// 2. wa_media downloads Status media with inline ImageContent, blocks firewalled Status senders,
	//    and returns inline ImageContent for Business Template header images.
	stDl, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_media", map[string]any{
		"chat": "status", "message_id": "st_img_ok",
	})
	if err != nil || stDl.IsError || len(stDl.Content) < 2 || !strings.Contains(extractText(stDl), "Downloaded status image") {
		t.Fatalf("wa_media status download failed: err=%v res=%+v", err, stDl)
	}
	stBlk, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_media", map[string]any{
		"chat": "status@broadcast", "message_id": "st_img_blk",
	})
	if err != nil || stBlk == nil || !stBlk.IsError || strings.Contains(extractText(stBlk), "Downloaded") {
		t.Fatalf("expected blocked status sender to be denied/hidden, got err=%v body=%s", err, extractText(stBlk))
	}
	tplDl, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_media", map[string]any{
		"chat": "Rahul Sharma", "message_id": "m_tpl_img",
	})
	if err != nil || tplDl.IsError || len(tplDl.Content) < 2 {
		t.Fatalf("expected inline ImageContent on template header image, got err=%v content_len=%d body=%s", err, len(tplDl.Content), extractText(tplDl))
	}

	// 3. wa_send native Event + Event RSVP + delete status via chat="status"
	evRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "event_name": "Sprint Review", "event_start": "2h", "event_end": "3h", "body": "Demo v0.10", "event_link": "https://meet.example.com/demo",
	})
	if err != nil || evRes.IsError || !strings.Contains(extractText(evRes), `Sent event "Sprint Review"`) {
		t.Fatalf("wa_send event failed: err=%v body=%s", err, extractText(evRes))
	}
	rsvpRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "reply_to_id": "mock_event_1", "event_rsvp": "going",
	})
	if err != nil || rsvpRes.IsError || !strings.Contains(extractText(rsvpRes), "RSVP'd going") {
		t.Fatalf("wa_send event_rsvp failed: err=%v body=%s", err, extractText(rsvpRes))
	}
	stDelSend, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "status", "delete_message_id": "st_img_ok",
	})
	if err != nil || stDelSend.IsError || !strings.Contains(extractText(stDelSend), "Deleted WhatsApp Status st_img_ok") {
		t.Fatalf("wa_send status delete failed: err=%v body=%s", err, extractText(stDelSend))
	}

	// 4. wa_manage: all 14 new v0.10.0 actions
	for _, tc := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"delete_for_me", map[string]any{"action": "delete_for_me", "chat": "Rahul Sharma", "message_id": "m1", "delete_media": true}, "ok:delete_for_me"},
		{"default_disappearing", map[string]any{"action": "default_disappearing", "duration": "7d"}, "ok:default_disappearing"},
		{"status_delete", map[string]any{"action": "status_delete", "message_id": "st_own_1"}, "Deleted WhatsApp Status st_own_1"},
		{"status_privacy", map[string]any{"action": "status_privacy"}, "WhatsApp Status privacy"},
		{"contact_qr_link", map[string]any{"action": "contact_qr_link", "reset_invite": false}, "ok:contact_qr_link"},
		{"resolve_link", map[string]any{"action": "resolve_link", "invite_link": "https://wa.me/qr/ABCDEF"}, "ok:resolve_link"},
		{"label_list", map[string]any{"action": "label_list"}, "ok:label_list"},
		{"label_edit", map[string]any{"action": "label_edit", "label": "lbl_vip", "name": "VIP", "text": "4"}, "ok:label_edit"},
		{"label_chat", map[string]any{"action": "label_chat", "chat": "Rahul Sharma", "label": "VIP", "enabled": true}, "ok:label_chat"},
		{"label_chat_batch", map[string]any{"action": "label_chat", "chats": []string{"Rahul Sharma", "Rahul Verma"}, "label": "VIP"}, "2 ok, 0 errors"},
		{"label_message", map[string]any{"action": "label_message", "chat": "Rahul Sharma", "message_id": "m1", "label": "VIP"}, "ok:label_message"},
		{"channel_info", map[string]any{"action": "channel_info", "chat": "120363999@newsletter"}, "ok:channel_info"},
		{"channel_mark_viewed", map[string]any{"action": "channel_mark_viewed", "chat": "120363999@newsletter", "server_id": 55}, "ok:channel_mark_viewed"},
		{"group_member_add_mode", map[string]any{"action": "group_member_add_mode", "chat": "Design Community", "enabled": true}, "ok:group_member_add_mode"},
		{"community_participants", map[string]any{"action": "community_participants", "chat": "Design Community"}, "ok:community_participants"},
	} {
		r, e := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", tc.args)
		if e != nil || r.IsError || !strings.Contains(extractText(r), tc.want) {
			t.Fatalf("wa_manage(%s) failed: err=%v isErr=%v body=%s", tc.name, e, r != nil && r.IsError, extractText(r))
		}
	}
	if len(mwa.actions) < 16 {
		t.Fatalf("expected >=16 mock actions recorded, got %d: %+v", len(mwa.actions), mwa.actions)
	}
}

func TestV20SecurityFirewallHardeningAndAtomicRateLimit(t *testing.T) {
	ctx := context.Background()
	ts, d, _, tokens := setupTestServer(t, true)
	now := time.Now().Unix()

	// 1. Blocked participant cannot be passed to mentions[] or group_create
	mentionBlk, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{
		"chat": "Rahul Sharma", "body": "hi", "mentions": []string{"911111111111@s.whatsapp.net"},
	})
	if err != nil || mentionBlk == nil || !mentionBlk.IsError || !strings.Contains(extractText(mentionBlk), "privacy firewall") {
		t.Fatalf("expected blocked mention refused, got err=%v body=%s", err, extractText(mentionBlk))
	}
	grpBlk, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "group_create", "name": "Leak", "participants": []string{"911111111111:0@S.WHATSAPP.NET"},
	})
	if err != nil || grpBlk == nil || !grpBlk.IsError || !strings.Contains(extractText(grpBlk), "privacy firewall") {
		t.Fatalf("expected blocked group_create participant refused, got err=%v body=%s", err, extractText(grpBlk))
	}

	// 2. AD-suffixed / uppercase JID cannot bypass wa_manage allowDirectJID
	bypassRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "user_info", "chat": "911111111111:0@S.WHATSAPP.NET",
	})
	if err != nil || bypassRes == nil || !bypassRes.IsError || !strings.Contains(extractText(bypassRes), "privacy firewall") {
		t.Fatalf("expected AD-suffixed blocked user_info refused, got err=%v body=%s", err, extractText(bypassRes))
	}

	// 3. schedule_list & autoreply_list must not leak count of blocked rows
	_ = d.CreateScheduledMessage(ctx, db.ScheduledMessage{
		ID: "sched_blk", ChatJID: "911111111111@s.whatsapp.net", Body: "secret", SendAt: now + 3600,
	})
	_ = d.CreateAutoReplyRule(ctx, db.AutoReplyRule{
		ID: "ar_blk", Name: "SecretRule", ChatJID: "911111111111@s.whatsapp.net", ReplyBody: "secret", CooldownSec: 60, Enabled: true,
	})
	sl, _ := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{"action": "schedule_list"})
	if !strings.Contains(extractText(sl), "Scheduled messages (0):") {
		t.Fatalf("schedule_list leaked blocked count: %s", extractText(sl))
	}
	al, _ := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{"action": "autoreply_list"})
	if !strings.Contains(extractText(al), "Auto-reply rules (0):") {
		t.Fatalf("autoreply_list leaked blocked count: %s", extractText(al))
	}

	// 4. wa_manage(action="channel_post") enforces send rate limit atomically
	p1, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "channel_post", "chat": "120363999@newsletter", "text": "post 1",
	})
	if err != nil || p1.IsError {
		t.Fatalf("first channel_post failed: err=%v body=%s", err, extractText(p1))
	}
	p2, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "channel_post", "chat": "120363999@newsletter", "text": "post 2",
	})
	if err != nil || p2 == nil || !p2.IsError || !strings.Contains(extractText(p2), "rate limited") {
		t.Fatalf("expected second immediate channel_post to be rate limited, got err=%v body=%s", err, extractText(p2))
	}

	// 5. Authenticated POST /shutdown requires Full token (rejects ReadOnly and GET)
	d2, _ := db.Open(":memory:")
	t.Cleanup(func() { _ = d2.Close() })
	svc := mcp.New(d2, &mockWA{paired: true}, tokens, t.TempDir())
	shutCh := make(chan struct{}, 1)
	svc.SetShutdownFunc(func() { shutCh <- struct{}{} })
	ts2 := httptest.NewServer(svc.Handler())
	t.Cleanup(ts2.Close)

	reqRO, _ := http.NewRequest(http.MethodPost, ts2.URL+"/shutdown", nil)
	reqRO.Header.Set("Authorization", "Bearer "+tokens.ReadOnly)
	if resp, err := http.DefaultClient.Do(reqRO); err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /shutdown with ReadOnly token, got err=%v resp=%v", err, resp)
	}
	reqFull, _ := http.NewRequest(http.MethodPost, ts2.URL+"/shutdown", nil)
	reqFull.Header.Set("Authorization", "Bearer "+tokens.Full)
	resp, err := http.DefaultClient.Do(reqFull)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /shutdown with Full token, got err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()
	select {
	case <-shutCh:
	case <-time.After(1 * time.Second):
		t.Fatal("expected shutdownFn to be invoked")
	}
}

func TestV20PhoneParityToolsAndRendering(t *testing.T) {
	t.Setenv("WACONNECT_SEND_DELAY_MS", "0")
	ctx := context.Background()
	ts, d, mock, tokens := setupTestServer(t, true)

	now := time.Now().Unix()
	chat := "919876540001@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: chat, Name: "Anand", Phone: "919876540001", LastMessageAt: now}},
		Messages: []db.Message{
			{ChatJID: chat, ID: "ev_1", SenderJID: chat, SenderName: "Anand", Timestamp: now - 10, MsgType: "event", Body: "[Event: Demo Day | 2026-12-12 10:00 UTC]"},
			{ChatJID: chat, ID: "m_kept", SenderJID: chat, SenderName: "Anand", Timestamp: now - 5, MsgType: "text", Body: "Keep this note"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = d.SetMessagePinned(ctx, chat, "ev_1", now+86400)
	_ = d.SetMessageKept(ctx, chat, "m_kept", true)
	_ = d.UpsertEventResponse(ctx, db.EventResponse{ChatJID: chat, EventMsgID: "ev_1", SenderJID: chat, SenderName: "Anand", Response: "going", Timestamp: now})
	_ = d.UpsertEventResponse(ctx, db.EventResponse{ChatJID: chat, EventMsgID: "ev_1", SenderJID: "p2@s.whatsapp.net", SenderName: "Priya", Response: "maybe", Timestamp: now + 1})

	// 1. wa_chat renders [pinned], [kept], and inline {RSVP: ...} tallies.
	res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{"chat": "Anand"})
	if err != nil || res.IsError {
		t.Fatalf("wa_chat failed: err=%v body=%s", err, extractText(res))
	}
	body := extractText(res)
	for _, want := range []string{"[pinned]", "[kept]", "{RSVP: going: 1 [Anand] / maybe: 1 [Priya]}"} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in wa_chat output:\n%s", want, body)
		}
	}

	// 2. Verify new wa_manage phone-parity actions route properly.
	for _, tc := range []map[string]any{
		{"action": "pin_message", "chat": "Anand", "message_id": "ev_1", "duration": "24h"},
		{"action": "unpin_message", "chat": "Anand", "message_id": "ev_1"},
		{"action": "keep_message", "chat": "Anand", "message_id": "m_kept"},
		{"action": "unkeep_message", "chat": "Anand", "message_id": "m_kept"},
		{"action": "lock_chat", "chat": "Anand"},
		{"action": "unlock_chat", "chat": "Anand"},
		{"action": "contacts_list", "text": "Anand", "limit": 10},
		{"action": "contact_save", "chat": "919876540002", "name": "Ravi"},
		{"action": "contact_delete", "chat": "919876540002"},
		{"action": "set_presence", "text": "available"},
		{"action": "order_details", "message_id": "ORD123", "text": "tok_b64"},
		{"action": "status_mute", "chat": "Anand"},
		{"action": "status_unmute", "chat": "Anand"},
		{"action": "status_reply", "chat": "Anand", "message_id": "st_1", "text": "Nice photo!"},
		{"action": "channel_delete_post", "chat": "120363999@newsletter", "server_id": 42},
		{"action": "channel_live_updates", "chat": "120363999@newsletter"},
		{"action": "group_list"},
		{"action": "community_create", "name": "AiRA Community", "description": "Updates"},
	} {
		r, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", tc)
		if err != nil || r == nil || r.IsError {
			t.Fatalf("wa_manage(%v) failed: err=%v body=%s", tc["action"], err, extractText(r))
		}
	}
	mock.mu.Lock()
	joinedActions := strings.Join(mock.actions, " | ")
	mock.mu.Unlock()
	for _, want := range []string{"pin_message", "keep_message", "lock_chat", "contact_save", "status_reply", "channel_delete_post", "community_create"} {
		if !strings.Contains(joinedActions, want) {
			t.Fatalf("expected %q recorded in mock.actions, got: %s", want, joinedActions)
		}
	}

	// 3. status_list rejects invalid duration cleanly instead of silently falling back.
	badSt, _ := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{"action": "status_list", "duration": "not-a-duration"})
	if badSt == nil || !badSt.IsError {
		t.Fatalf("expected error on invalid status_list duration, got %s", extractText(badSt))
	}

	// 4. autoreply_add accepts day/week cooldown durations (e.g. 1d, 1w).
	arRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "autoreply_add", "name": "OOO", "text": "Out of office", "duration": "1d",
	})
	if err != nil || arRes.IsError || !strings.Contains(extractText(arRes), "cooldown=86400s") {
		t.Fatalf("expected 1d cooldown=86400s, got err=%v body=%s", err, extractText(arRes))
	}
}

func TestV20CallToolFirewallRateLimitAndTranscription(t *testing.T) {
	ctx := context.Background()
	ts, d, mock, tokens := setupTestServer(t, true)
	now := time.Now().Unix()
	peer := "919876541234@s.whatsapp.net"
	blk := "919876549999@s.whatsapp.net"
	_ = d.UpsertChats(ctx, []db.Chat{
		{JID: peer, Name: "Karthik", Phone: "919876541234", LastMessageAt: now},
		{JID: blk, Name: "BlockedPeer", Phone: "919876549999", LastMessageAt: now},
	})
	_ = d.SetChatBlocked(ctx, blk, true)

	// 1. Calling a blocked contact is hidden by name AND refused by JID/phone via privacy firewall.
	rBlkName, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "call", "chat": "BlockedPeer",
	})
	if err != nil || rBlkName == nil || !rBlkName.IsError {
		t.Fatalf("expected blocked contact name hidden/refused on wa_call, got err=%v body=%s", err, extractText(rBlkName))
	}
	rBlkJID, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "call", "chat": "919876549999",
	})
	if err != nil || rBlkJID == nil || !rBlkJID.IsError || !strings.Contains(extractText(rBlkJID), "privacy firewall") {
		t.Fatalf("expected firewall refusal on wa_call(blocked phone), got err=%v body=%s", err, extractText(rBlkJID))
	}

	// 2. Outbound call succeeds and rate-limits immediate second outbound call.
	r1, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "call", "chat": "Karthik", "video": true,
	})
	if err != nil || r1.IsError {
		t.Fatalf("first wa_call failed: err=%v body=%s", err, extractText(r1))
	}
	r2, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "call", "chat": "Karthik",
	})
	if err != nil || r2 == nil || !r2.IsError || !strings.Contains(extractText(r2), "rate limited") {
		t.Fatalf("expected immediate second outbound call rate limited, got err=%v body=%s", err, extractText(r2))
	}

	// 3. Call controls (status, record, play, video, react, link, hangup) route cleanly.
	for _, tc := range []map[string]any{
		{"action": "status"},
		{"action": "record", "auto_record": true},
		{"action": "play", "speak": "Hello from waconnect"},
		{"action": "video", "video_action": "start"},
		{"action": "react", "emoji": "👍"},
		{"action": "link", "video": true},
		{"action": "hangup"},
	} {
		res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", tc)
		if err != nil || res == nil || res.IsError {
			t.Fatalf("wa_call(%v) failed: err=%v body=%s", tc["action"], err, extractText(res))
		}
	}
	mock.mu.Lock()
	joined := strings.Join(mock.actions, " | ")
	mock.mu.Unlock()
	if !strings.Contains(joined, "manage_call:call:"+peer) || !strings.Contains(joined, "manage_call:link:") {
		t.Fatalf("missing call dispatches in mock.actions: %s", joined)
	}

	// 4. Call recording local transcription with OTP redaction.
	wavPath := filepath.Join(t.TempDir(), "call_tx.wav")
	_ = os.WriteFile(wavPath, []byte("RIFFmockwav"), 0o600)
	_ = d.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "call_tx_1", ChatJID: peer, ChatName: "Karthik", Direction: "outbound", MediaType: "voice",
		StartedAt: now - 20, EndedAt: now, DurationSec: 20, AudioPath: wavPath, Status: "ended",
	})
	t.Setenv("WACONNECT_TRANSCRIBE_CMD", `sh -c "printf 'Meeting confirmed, verification code 445566'" -- {file}`)
	txRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "recordings", "call_id": "call_tx_1", "transcribe": true,
	})
	if err != nil || txRes.IsError {
		t.Fatalf("wa_call recordings transcribe failed: err=%v body=%s", err, extractText(txRes))
	}
	txBody := extractText(txRes)
	if !strings.Contains(txBody, "Meeting confirmed") || !strings.Contains(txBody, "[REDACTED_OTP]") || strings.Contains(txBody, "445566") {
		t.Fatalf("expected OTP-redacted transcript, got: %s", txBody)
	}

	// 5. Refusing transcription while a call is still actively recording.
	_ = d.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "call_live_rec", ChatJID: peer, Direction: "outbound", MediaType: "voice",
		StartedAt: now, AudioPath: wavPath, Status: "recording",
	})
	recBusy, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_call", map[string]any{
		"action": "recordings", "call_id": "call_live_rec", "transcribe": true,
	})
	if err != nil || recBusy == nil || !recBusy.IsError || !strings.Contains(extractText(recBusy), "still recording") {
		t.Fatalf("expected error transcribing active recording, got err=%v body=%s", err, extractText(recBusy))
	}

	// 6. Batch wa_manage rejects status_reply and forwards Name + looked-up SenderJID/FromMe.
	srBatch, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "status_reply", "chats": []string{peer}, "message_id": "st1", "text": "nice!",
	})
	if err != nil || srBatch == nil || !srBatch.IsError || !strings.Contains(extractText(srBatch), "cannot be run in batch") {
		t.Fatalf("expected status_reply rejected in batch chats[], got err=%v body=%s", err, extractText(srBatch))
	}
	_ = d.UpsertMessage(ctx, db.Message{
		ChatJID: peer, ID: "m_star_1", SenderJID: "me@s.whatsapp.net", FromMe: true, Timestamp: now, MsgType: "text", Body: "important",
	})
	batchSave, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "contact_save", "chats": []string{peer}, "name": "Karthik R",
	})
	if err != nil || batchSave.IsError {
		t.Fatalf("batch contact_save failed: err=%v body=%s", err, extractText(batchSave))
	}
	batchStar, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_manage", map[string]any{
		"action": "star", "chats": []string{peer}, "message_id": "m_star_1",
	})
	if err != nil || batchStar.IsError {
		t.Fatalf("batch star failed: err=%v body=%s", err, extractText(batchStar))
	}
	mock.mu.Lock()
	reqs := append([]wa.ManageChatReq(nil), mock.manageReqs...)
	mock.mu.Unlock()
	var sawName, sawFromMe bool
	for _, r := range reqs {
		if r.Action == "contact_save" && r.Name == "Karthik R" {
			sawName = true
		}
		if r.Action == "star" && r.MessageID == "m_star_1" && r.FromMe && r.SenderJID == "me@s.whatsapp.net" {
			sawFromMe = true
		}
	}
	if !sawName || !sawFromMe {
		t.Fatalf("expected batch dispatch to forward Name and looked-up SenderJID/FromMe, got reqs=%+v", reqs)
	}
}

func TestMCPWhatsAppNativeAndZipExport(t *testing.T) {
	ctx := context.Background()
	ts, d, _, tokens := setupTestServer(t, true)

	alice := "919876543210@s.whatsapp.net"
	blocked := "911111111111@s.whatsapp.net"
	now := time.Now().Unix()
	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: alice, Name: "Rahul Sharma", Phone: "919876543210", LastMessageAt: now},
			{JID: blocked, Name: "Blocked User", Phone: "911111111111", LastMessageAt: now},
		},
		Messages: []db.Message{
			{ChatJID: alice, ID: "m1", SenderJID: alice, Timestamp: now - 120, MsgType: "text", Body: "Hi there\nHow are you?"},
			{ChatJID: alice, ID: "m2", SenderJID: "me@s.whatsapp.net", FromMe: true, Timestamp: now - 60, MsgType: "text", Body: "My OTP is 654321"},
			{ChatJID: alice, ID: "m3", SenderJID: alice, Timestamp: now - 30, MsgType: "image", MediaMime: "image/png", MediaCaption: "Mock shot", MediaDirectPath: "/v/t62/shot", MediaKey: []byte{1, 2, 3}},
			{ChatJID: blocked, ID: "b1", SenderJID: blocked, Timestamp: now - 10, MsgType: "text", Body: "Hidden secret"},
		},
	})
	_ = d.SetChatBlocked(ctx, blocked, true)

	// 1. wa_chat(export_format="whatsapp") produces WhatsApp native .txt with PushName & OTP redaction.
	waRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{
		"chat": "Rahul Sharma", "export_format": "whatsapp",
	})
	if err != nil || waRes.IsError {
		t.Fatalf("wa_chat(whatsapp) failed: err=%v body=%s", err, extractText(waRes))
	}
	waOut := extractText(waRes)
	idx := strings.Index(waOut, "-> ")
	if idx < 0 {
		t.Fatalf("missing output path in: %s", waOut)
	}
	txtPath := strings.TrimSpace(waOut[idx+3:])
	rawTxt, err := os.ReadFile(txtPath)
	if err != nil {
		t.Fatalf("read exported whatsapp txt %q: %v", txtPath, err)
	}
	txtStr := string(rawTxt)
	if !strings.Contains(txtStr, " - Rahul Sharma: Hi there\nHow are you?\n") ||
		!strings.Contains(txtStr, " - TestUser: My OTP is [REDACTED_OTP]\n") ||
		!strings.Contains(txtStr, " - Rahul Sharma: <Media omitted>\nMock shot\n") {
		t.Fatalf("unexpected whatsapp export content:\n%s", txtStr)
	}

	// 2. wa_chat(export_format="zip") downloads media via DownloadMedia and bundles _chat.txt + media in .zip.
	zipRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{
		"chat": "Rahul Sharma", "export_format": "zip",
	})
	if err != nil || zipRes.IsError {
		t.Fatalf("wa_chat(zip) failed: err=%v body=%s", err, extractText(zipRes))
	}
	zipOut := extractText(zipRes)
	if !strings.Contains(zipOut, "1 media attached") {
		t.Fatalf("expected 1 media attached in zip summary, got: %s", zipOut)
	}
	zIdx := strings.Index(zipOut, "-> ")
	zipPath := strings.TrimSpace(zipOut[zIdx+3:])
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		t.Fatalf("open exported zip %q: %v", zipPath, err)
	}
	defer func() { _ = zr.Close() }()
	var gotChatTxt string
	var gotMedia bool
	for _, zf := range zr.File {
		rc, _ := zf.Open()
		b, _ := io.ReadAll(rc)
		_ = rc.Close()
		if zf.Name == "_chat.txt" {
			gotChatTxt = string(b)
		} else if strings.HasPrefix(zf.Name, "00000001-") && strings.Contains(string(b), "mockpngdata") {
			gotMedia = true
		}
	}
	if !gotMedia || !strings.Contains(gotChatTxt, "<attached: 00000001-") {
		t.Fatalf("expected attached media + _chat.txt reference in zip, gotMedia=%v chatTxt:\n%s", gotMedia, gotChatTxt)
	}

	// 3. Blocked chat cannot be exported via whatsapp or zip.
	blkRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.ReadOnly, "wa_chat", map[string]any{
		"chat": "Blocked User", "export_format": "zip",
	})
	if err != nil || blkRes == nil || !blkRes.IsError {
		t.Fatalf("expected blocked chat export denied, got err=%v body=%s", err, extractText(blkRes))
	}
}

func TestPairDeviceIdentityOverride(t *testing.T) {
	ctx := context.Background()
	ts, _, ctrl, tokens := setupTestServer(t, true)

	// Calling wa_pair with device_name while already paired (without reset=true) must NOT mutate identity.
	res, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_pair", map[string]any{
		"device_name": "whatsmeow",
	})
	if err != nil || res == nil || res.IsError {
		t.Fatalf("wa_pair paired check failed: err=%v body=%s", err, extractText(res))
	}
	ctrl.mu.Lock()
	if ctrl.deviceName != "" {
		t.Fatalf("expected device identity untouched while paired without reset, got %q", ctrl.deviceName)
	}
	ctrl.paired = false
	ctrl.mu.Unlock()

	// Calling wa_pair with device_name/device_platform when unpaired applies override and refreshes QR.
	res, err = mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_pair", map[string]any{
		"device_name":     "whatsmeow",
		"device_platform": "chrome",
	})
	if err != nil || res == nil || res.IsError {
		t.Fatalf("wa_pair override failed: err=%v body=%s", err, extractText(res))
	}
	ctrl.mu.Lock()
	gotName, gotPlat, gotRestarts := ctrl.deviceName, ctrl.devicePlat, ctrl.restartCnt
	ctrl.mu.Unlock()
	if gotName != "whatsmeow" || gotPlat != "chrome" || gotRestarts == 0 {
		t.Fatalf("expected override whatsmeow/chrome with RestartPairing, got name=%q plat=%q restarts=%d", gotName, gotPlat, gotRestarts)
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
