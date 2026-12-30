package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/mcp"
)

func postRawRPC(t testing.TB, url, token string, req map[string]any) []byte {
	t.Helper()
	b, _ := json.Marshal(req)
	httpReq, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP %d: %s", resp.StatusCode, string(out))
	}
	return out
}

// TestAgentErgonomicsEvalSuite verifies the 12 convergence criteria for optimal 1-turn MCP ergonomics.
func TestAgentErgonomicsEvalSuite(t *testing.T) {
	ts, d, mwa, tokens := setupTestServer(t, true)
	ctx := context.Background()
	now := time.Now().Unix()

	// Seed rich realistic scenarios: group chat, reply chain, filename-only PDF, punctuation name, stub chat, long message.
	if err := d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "915555555555@s.whatsapp.net", Phone: "915555555555", FullName: "Anand (Work)"},
		},
		Chats: []db.Chat{
			{JID: "120363000001@g.us", Name: "Product Team", IsGroup: true, LastMessageAt: now - 10},
			{JID: "910000000000@s.whatsapp.net", Name: "Empty Stub", Phone: "910000000000", LastMessageAt: 0},
		},
		Messages: []db.Message{
			{
				ChatJID: "120363000001@g.us", ChatName: "Product Team", ID: "g1",
				SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
				Timestamp: now - 500, MsgType: "text", Body: "Are we deploying v0.5.0 at 9pm?",
			},
			{
				ChatJID: "120363000001@g.us", ChatName: "Product Team", ID: "g2",
				SenderJID: "915555555555@s.whatsapp.net", SenderName: "Anand (Work)",
				Timestamp: now - 10, MsgType: "text", Body: "Yes, deployed staging and all checks passed!", ReplyToID: "g1",
			},
			{
				ChatJID: "915555555555@s.whatsapp.net", ChatName: "Anand (Work)", ID: "f1",
				SenderJID: "915555555555@s.whatsapp.net", SenderName: "Anand (Work)",
				Timestamp: now - 20, MsgType: "document", MediaFilename: "invoice_nov.pdf",
			},
			{
				ChatJID: "915555555555@s.whatsapp.net", ChatName: "Anand (Work)", ID: "f2",
				SenderJID: "915555555555@s.whatsapp.net", SenderName: "Anand (Work)",
				Timestamp: now - 15, MsgType: "text", Body: strings.Repeat("Long message payload. ", 700),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. tools/list wire byte budget (< 32 KB with 100% parameter descriptions, titles, annotations, and zero outputSchema).
	tlRaw := postRawRPC(t, ts.URL+"/mcp", tokens.Full, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": map[string]any{}})
	if len(tlRaw) >= 32000 {
		t.Fatalf("tools/list exceeded 32000B budget: got %dB\n%s", len(tlRaw), string(tlRaw))
	}
	if bytes.Contains(tlRaw, []byte("outputSchema")) {
		t.Fatalf("tools/list unexpectedly contains outputSchema: %s", string(tlRaw))
	}
	var tlParsed struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				Title       string         `json:"title"`
				Description string         `json:"description"`
				Annotations map[string]any `json:"annotations"`
				InputSchema struct {
					Properties map[string]struct {
						Description string `json:"description"`
					} `json:"properties"`
				} `json:"inputSchema"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(tlRaw, &tlParsed); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	for _, tool := range tlParsed.Result.Tools {
		if strings.TrimSpace(tool.Title) == "" || strings.TrimSpace(tool.Description) == "" {
			t.Fatalf("tool %q missing title or description", tool.Name)
		}
		if len(tool.Annotations) < 4 {
			t.Fatalf("tool %q missing full 4-field MCP annotations: %+v", tool.Name, tool.Annotations)
		}
		for propName, prop := range tool.InputSchema.Properties {
			if strings.TrimSpace(prop.Description) == "" {
				t.Fatalf("tool %q property %q missing schema description", tool.Name, propName)
			}
		}
	}

	// 2. Resources, dynamic ResourceTemplate (whatsapp://chat/{chat}), and 3 native Prompts.
	chatResTxt, err := mcp.ReadResource(ctx, ts.URL+"/mcp", tokens.Full, "whatsapp://chat/Product%20Team")
	if err != nil || !strings.Contains(chatResTxt, "deployed staging") || !strings.Contains(chatResTxt, "<whatsapp_messages>") {
		t.Fatalf("whatsapp://chat/{chat} resource template failed: err=%v body=%s", err, chatResTxt)
	}
	briefResTxt, err := mcp.ReadResource(ctx, ts.URL+"/mcp", tokens.Full, "whatsapp://brief")
	if err != nil || !strings.Contains(briefResTxt, "<whatsapp_messages>") {
		t.Fatalf("whatsapp://brief resource failed: err=%v body=%s", err, briefResTxt)
	}
	prompts, err := mcp.ListPrompts(ctx, ts.URL+"/mcp", tokens.Full)
	if err != nil || len(prompts) != 3 {
		t.Fatalf("expected 3 prompts, got %v (err=%v)", prompts, err)
	}
	pr, err := mcp.GetPrompt(ctx, ts.URL+"/mcp", tokens.Full, "catch_up", map[string]string{"hours": "12"})
	if err != nil || len(pr.Messages) == 0 {
		t.Fatalf("GetPrompt catch_up failed: err=%v", err)
	}

	// 3. 1-turn stemmed FTS5 ('deploy' -> 'deployed') + filename search ('invoice' -> invoice_nov.pdf).
	stemRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_search", map[string]any{"query": "deploy"})
	if err != nil || !strings.Contains(extractText(stemRes), "deployed staging") {
		t.Fatalf("stemmed search failed: err=%v body=%s", err, extractText(stemRes))
	}
	fnRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_search", map[string]any{"query": "invoice"})
	if err != nil || !strings.Contains(extractText(fnRes), "invoice_nov.pdf") {
		t.Fatalf("filename search failed: err=%v body=%s", err, extractText(fnRes))
	}

	// 4. 1-turn fuzzy token-set ('anand work') + typo ('Rahull Sharma') chat resolution.
	tokRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "anand work"})
	if err != nil || tokRes.IsError || !strings.Contains(extractText(tokRes), "invoice_nov.pdf") {
		t.Fatalf("token-set wa_chat failed: err=%v body=%s", err, extractText(tokRes))
	}
	typoRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "Rahull Sharma"})
	if err != nil || typoRes.IsError || !strings.Contains(extractText(typoRes), "Checking CI pipeline status") {
		t.Fatalf("typo wa_chat failed: err=%v body=%s", err, extractText(typoRes))
	}

	// 5. Smart read-only disambiguation on wa_chat('Rahul') returns top match + 'Also matched:', while wa_send refuses!
	readAmbig, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "Rahul"})
	if err != nil || readAmbig.IsError || !strings.Contains(extractText(readAmbig), "Also matched:") {
		t.Fatalf("expected 1-turn read disambiguation with 'Also matched:', got err=%v isErr=%v body=%s", err, readAmbig.IsError, extractText(readAmbig))
	}
	sendAmbig, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_send", map[string]any{"chat": "Rahul", "body": "Hi"})
	if err != nil || !strings.Contains(extractText(sendAmbig), "NOT sent") || len(mwa.sent) != 0 {
		t.Fatalf("expected strict ambiguity refusal on wa_send, got sent=%d body=%s", len(mwa.sent), extractText(sendAmbig))
	}

	// 6. Multi-chat batch read (chats[]) fetches multiple threads in 1 call.
	batchRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{
		"chats": []string{"Rahul Sharma", "Product Team"},
	})
	batchTxt := extractText(batchRes)
	if err != nil || batchRes.IsError || !strings.Contains(batchTxt, "Checking CI pipeline status") || !strings.Contains(batchTxt, "deployed staging") {
		t.Fatalf("batch chats[] read failed: err=%v body=%s", err, batchTxt)
	}

	// 7. Inline quoted reply preview resolves g1 author + text inside g2 even when limit=1 excludes g1 from window!
	quoteRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{
		"chat": "Product Team", "limit": 1,
	})
	quoteTxt := extractText(quoteRes)
	if err != nil || !strings.Contains(quoteTxt, `(re Rahul Sharma: "Are we deploying v0.5.0 at 9pm?")`) {
		t.Fatalf("expected inline quoted reply author+preview from batch DB lookup, got:\n%s", quoteTxt)
	}

	// 7b. Fallback to embedded ReplySender/ReplyPreview when quoted message isn't stored locally.
	if err := d.UpsertMessage(ctx, db.Message{
		ChatJID: "120363000001@g.us", ID: "g3", SenderJID: "919876543210@s.whatsapp.net", SenderName: "Rahul Sharma",
		Timestamp: now - 5, MsgType: "text", Body: "Done!",
		ReplyToID: "old-unsynced-msg", ReplySender: "Priya", ReplyPreview: "Please share the link with OTP 654321",
	}); err != nil {
		t.Fatal(err)
	}
	fbRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{
		"chat": "Product Team", "limit": 1,
	})
	fbTxt := extractText(fbRes)
	if err != nil || !strings.Contains(fbTxt, `(re Priya: "Please share the link with OTP [REDACTED_OTP]")`) {
		t.Fatalf("expected embedded quoted reply fallback with OTP redaction, got:\n%s", fbTxt)
	}

	// 8. Default browse hides 0-message stub chats ('Empty Stub').
	browseRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{})
	if err != nil || strings.Contains(extractText(browseRes), "Empty Stub") {
		t.Fatalf("expected 0-message stub chat hidden in default browse, got:\n%s", extractText(browseRes))
	}

	// 9. Self-correcting isError:true messages for blocked & missing chats.
	blkRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "911111111111@s.whatsapp.net"})
	if err != nil || blkRes == nil || !blkRes.IsError || !strings.Contains(extractText(blkRes), "Do not retry") {
		t.Fatalf("expected self-correcting isError on blocked chat, got err=%v res=%+v", err, blkRes)
	}
	missRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "NonExistentPersonXYZ"})
	if err != nil || missRes == nil || !missRes.IsError || !strings.Contains(extractText(missRes), "wa_chat(query=") {
		t.Fatalf("expected actionable remediation in isError for missing chat, got err=%v body=%s", err, extractText(missRes))
	}

	// 10. Graceful 12KB payload truncation guardrail on oversized message.
	longRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"chat": "Anand (Work)"})
	longTxt := extractText(longRes)
	if err != nil || !strings.Contains(longTxt, "[truncated at 12KB") || len([]rune(longTxt)) > 12200 {
		t.Fatalf("expected 12KB graceful truncation guardrail, len=%d", len([]rune(longTxt)))
	}

	// 11. Zero-bloat disk export via wa_chat(export_format) — single chat & full archive, respecting firewall + OTP redaction.
	expRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_chat", map[string]any{"export_format": "md"})
	expTxt := extractText(expRes)
	if err != nil || expRes.IsError || !strings.Contains(expTxt, "Exported ") {
		t.Fatalf("wa_chat export failed: err=%v body=%s", err, expTxt)
	}
	parts := strings.Split(expTxt, " -> ")
	if len(parts) != 2 {
		t.Fatalf("unexpected export output format: %s", expTxt)
	}
	expFileRaw, err := os.ReadFile(strings.TrimSpace(parts[1]))
	if err != nil || strings.Contains(string(expFileRaw), "Family Secret") || strings.Contains(string(expFileRaw), "739104") || !strings.Contains(string(expFileRaw), "[REDACTED_OTP]") {
		t.Fatalf("exported file failed firewall/OTP check: err=%v", err)
	}

	// 12. wa_media download returns saved path + inline ImageContent for images.
	_ = d.UpsertMessage(ctx, db.Message{
		ChatJID: "915555555555@s.whatsapp.net", ID: "img_eval", SenderJID: "915555555555@s.whatsapp.net",
		Timestamp: now - 5, MsgType: "image", MediaMime: "image/png", MediaDirectPath: "/v/img", MediaKey: []byte{1, 2, 3},
	})
	mediaRes, err := mcp.CallTool(ctx, ts.URL+"/mcp", tokens.Full, "wa_media", map[string]any{"chat": "anand work", "message_id": "img_eval"})
	if err != nil || mediaRes.IsError || !strings.Contains(extractText(mediaRes), "Downloaded image") {
		t.Fatalf("wa_media failed: err=%v body=%s", err, extractText(mediaRes))
	}
	var gotInlineImg bool
	for _, c := range mediaRes.Content {
		if ic, ok := c.(*sdkmcp.ImageContent); ok && ic.MIMEType == "image/png" {
			gotInlineImg = true
		}
	}
	if !gotInlineImg {
		t.Fatalf("expected inline ImageContent from wa_media")
	}

	// 13. Full wa_send modes (media upload, location, poll, edit, delete) + wa_manage (archive, check_whatsapp, group_info, group_create).
	tmpFile := filepath.Join(t.TempDir(), "sample.txt")
	_ = os.WriteFile(tmpFile, []byte("hello attachment"), 0o600)
	for _, tc := range []struct {
		name string
		tool string
		args map[string]any
		want string
	}{
		{"send_media", "wa_send", map[string]any{"chat": "Rahul Sharma", "file_path": tmpFile, "caption": "spec"}, "Sent media"},
		{"send_location", "wa_send", map[string]any{"chat": "Rahul Sharma", "latitude": 12.9716, "longitude": 77.5946, "location_name": "Bengaluru"}, "Sent location"},
		{"send_poll", "wa_send", map[string]any{"chat": "Rahul Sharma", "poll_question": "Lunch?", "poll_options": []string{"Dosa", "Biryani"}}, "Sent poll"},
		{"edit_msg", "wa_send", map[string]any{"chat": "Rahul Sharma", "edit_message_id": "m1", "body": "Updated text"}, "Edited message"},
		{"delete_msg", "wa_send", map[string]any{"chat": "Rahul Sharma", "delete_message_id": "m1"}, "Deleted message"},
		{"manage_archive", "wa_manage", map[string]any{"action": "archive", "chat": "Rahul Sharma"}, "ok:archive"},
		{"manage_check_wa", "wa_manage", map[string]any{"action": "check_whatsapp", "phones": []string{"919876543210"}}, "ok:check_whatsapp"},
		{"manage_group_info", "wa_manage", map[string]any{"action": "group_info", "chat": "Product Team"}, "ok:group_info"},
		{"manage_group_create", "wa_manage", map[string]any{"action": "group_create", "name": "Launch Ops", "participants": []string{"Rahul Sharma"}}, "ok:group_create"},
	} {
		// Fresh server per send test so 2s rate limiter doesn't interfere.
		subTS, subD, _, subTok := setupTestServer(t, true)
		_ = subD.UpsertChats(ctx, []db.Chat{{JID: "120363000001@g.us", Name: "Product Team", IsGroup: true, LastMessageAt: now}})
		r, e := mcp.CallTool(ctx, subTS.URL+"/mcp", subTok.Full, tc.tool, tc.args)
		if e != nil || r.IsError || !strings.Contains(extractText(r), tc.want) {
			t.Fatalf("%s failed: err=%v isErr=%v body=%s", tc.name, e, r != nil && r.IsError, extractText(r))
		}
	}
}

func BenchmarkMCPHotPaths(b *testing.B) {
	d, err := db.Open(b.TempDir() + "/mcp_bench.db")
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()

	ctx := context.Background()
	now := time.Now().Unix()
	contacts := make([]db.Contact, 200)
	for i := range contacts {
		contacts[i] = db.Contact{
			JID:      fmt.Sprintf("9190000%05d@s.whatsapp.net", i),
			Phone:    fmt.Sprintf("9190000%05d", i),
			FullName: fmt.Sprintf("Contact Person %d", i),
		}
	}
	msgs := make([]db.Message, 2000)
	for i := range msgs {
		msgs[i] = db.Message{
			ChatJID:    fmt.Sprintf("9190000%05d@s.whatsapp.net", i%50),
			ID:         fmt.Sprintf("m_%d", i),
			SenderJID:  fmt.Sprintf("9190000%05d@s.whatsapp.net", i%50),
			SenderName: fmt.Sprintf("Contact Person %d", i%50),
			Timestamp:  now - int64(2000-i),
			MsgType:    "text",
			Body:       "Quarterly launch checklist and WhatsApp latency verification",
		}
	}
	if err := d.UpsertBatch(ctx, db.Batch{Contacts: contacts, Messages: msgs}); err != nil {
		b.Fatal(err)
	}

	tokens := mcp.Tokens{Full: "wac_bench_tok_1234567890", ReadOnly: "wac_ro_bench_tok_1234567890"}
	svc := mcp.New(d, &mockWA{paired: true}, tokens, b.TempDir())
	ts := httptest.NewServer(svc.Handler())
	defer ts.Close()

	cases := []struct {
		name string
		req  map[string]any
	}{
		{"tools_list", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": map[string]any{}}},
		{"wa_brief", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "wa_brief", "arguments": map[string]any{}}}},
		{"wa_chat_read", map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": "wa_chat", "arguments": map[string]any{"chat": "Contact Person 42"}}}},
		{"wa_search", map[string]any{"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": map[string]any{"name": "wa_search", "arguments": map[string]any{"query": "latency"}}}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var lastBytes int
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := postRawRPC(b, ts.URL+"/mcp", tokens.Full, tc.req)
				lastBytes = len(out)
			}
			b.ReportMetric(float64(lastBytes), "wire_B")
		})
	}
}
