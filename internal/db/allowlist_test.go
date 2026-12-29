package db_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestAllowlistAndSendAllowlistModesWithCrossProcessSync(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "allowlist.db")
	d1, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("open d1: %v", err)
	}
	defer func() { _ = d1.Close() }()
	d2, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("open d2: %v", err)
	}
	defer func() { _ = d2.Close() }()

	now := time.Now().Unix()
	alice := "919800111111@s.whatsapp.net"
	bob := "919800222222@s.whatsapp.net"
	if err := d1.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: alice, Name: "Alice", Phone: "919800111111", LastMessageAt: now - 10, LastMessageText: "Hi from Alice"},
			{JID: bob, Name: "Bob", Phone: "919800222222", LastMessageAt: now - 5, LastMessageText: "Secret from Bob"},
		},
		Messages: []db.Message{
			{ChatJID: alice, ID: "a1", SenderJID: alice, SenderName: "Alice", Timestamp: now - 10, MsgType: "text", Body: "Hi from Alice"},
			{ChatJID: bob, ID: "b1", SenderJID: bob, SenderName: "Bob", Timestamp: now - 5, MsgType: "text", Body: "Secret from Bob"},
		},
	}); err != nil {
		t.Fatalf("seed chats: %v", err)
	}

	// Default mode is blocklist: both Alice and Bob are accessible.
	if d1.FirewallMode() != db.FirewallModeBlocklist || d1.IsBlocked(alice) || d1.IsBlocked(bob) {
		t.Fatalf("expected default blocklist mode to allow both chats")
	}

	// Switch to strict allowlist mode with ONLY Alice allowed via d1 (simulating CLI).
	if err := d1.SetChatAllowed(ctx, alice, true); err != nil {
		t.Fatalf("allow alice: %v", err)
	}
	if _, err := d1.SetFirewallMode(ctx, db.FirewallModeAllowlist); err != nil {
		t.Fatalf("set allowlist mode: %v", err)
	}

	// d1 sees ONLY Alice; Bob is fail-closed across IsBlocked, ListChats, and SearchMessages.
	if d1.IsBlocked(alice) {
		t.Fatal("Alice should be allowed in allowlist mode")
	}
	if !d1.IsBlocked(bob) || !d1.IsSendBlocked(bob) {
		t.Fatal("Bob must be blocked in strict allowlist mode")
	}
	chats, err := d1.ListChats(ctx, db.ListFilter{Limit: 20})
	if err != nil || len(chats) != 1 || chats[0].JID != alice {
		t.Fatalf("expected only Alice in ListChats under allowlist mode, got %+v err=%v", chats, err)
	}
	hits, err := d1.SearchMessages(ctx, db.SearchOptions{Query: "Secret", Limit: 10})
	if err != nil || len(hits) != 0 {
		t.Fatalf("Bob's message must not appear in SearchMessages under allowlist mode, got %+v", hits)
	}

	// Cross-process sync: d2 must immediately pick up allowlist mode via .fw stamp!
	d2.SyncExternalFirewall(ctx)
	if d2.FirewallMode() != db.FirewallModeAllowlist || !d2.IsBlocked(bob) || d2.IsBlocked(alice) {
		t.Fatalf("expected d2 to sync allowlist mode from .fw stamp (mode=%q bobBlk=%v aliceBlk=%v)", d2.FirewallMode(), d2.IsBlocked(bob), d2.IsBlocked(alice))
	}

	// Explicit block MUST still override allowlist!
	if err := d1.SetChatBlocked(ctx, alice, true); err != nil {
		t.Fatalf("block alice: %v", err)
	}
	if !d1.IsBlocked(alice) {
		t.Fatal("explicit block must override allowlist")
	}
	_ = d1.SetChatBlocked(ctx, alice, false)

	// Switch to send_allowlist mode: Bob is readable again, but sending to Bob stays blocked!
	if _, err := d1.SetFirewallMode(ctx, db.FirewallModeSendAllowlist); err != nil {
		t.Fatalf("set send_allowlist mode: %v", err)
	}
	if d1.IsBlocked(bob) {
		t.Fatal("Bob should be readable in send_allowlist mode")
	}
	if !d1.IsSendBlocked(bob) {
		t.Fatal("sending to Bob must be blocked in send_allowlist mode")
	}
	if d1.IsSendBlocked(alice) {
		t.Fatal("sending to Alice should be allowed in send_allowlist mode")
	}

	// ResolveChatAny still finds Bob even under strict allowlist mode (so CLI can allow him).
	_, _ = d1.SetFirewallMode(ctx, db.FirewallModeAllowlist)
	found, _ := d1.ResolveChatAny("Bob")
	if found == nil || found.JID != bob {
		t.Fatalf("expected ResolveChatAny to locate Bob for CLI firewall allow, got %+v", found)
	}
}
