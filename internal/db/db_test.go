package db_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestRedactOTPAndParseTimeSpec(t *testing.T) {
	cases := []struct{ in, want string }{
		{"Your HDFC OTP is 482910. Do not share.", "Your HDFC OTP is [REDACTED_OTP]. Do not share."},
		{"Google verification code: G-991234", "Google verification code: [REDACTED_OTP]"},
		{"Let's meet at 1430 near Indiranagar", "Let's meet at 1430 near Indiranagar"},
	}
	for _, tc := range cases {
		if got := db.RedactOTP(tc.in); got != tc.want {
			t.Errorf("RedactOTP(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, spec := range []string{"24h", "7d", "2w", "today", "yesterday", "2026-11-30"} {
		ts, err := db.ParseTimeSpec(spec, now)
		if err != nil || ts <= 0 {
			t.Fatalf("ParseTimeSpec(%q) failed: ts=%d err=%v", spec, ts, err)
		}
	}
}

func TestResolveChatBriefAndContextSearch(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	now := time.Now().Unix()
	err = d.UpsertBatch(ctx, db.Batch{
		LIDs: [][2]string{{"999999@lid", "911111111111@s.whatsapp.net"}},
		Contacts: []db.Contact{
			{JID: "912222222222@s.whatsapp.net", Phone: "912222222222", FullName: "Rahul Sharma"},
			{JID: "913333333333@s.whatsapp.net", Phone: "913333333333", FullName: "Rahul Nair"},
		},
		Messages: []db.Message{
			{ChatJID: "911111111111@s.whatsapp.net", ID: "s1", SenderJID: "911111111111@s.whatsapp.net", SenderName: "Mom", Timestamp: now - 30, MsgType: "text", Body: "Family secret details"},
			{ChatJID: "912222222222@s.whatsapp.net", ID: "m1", SenderJID: "912222222222@s.whatsapp.net", SenderName: "Rahul Sharma", Timestamp: now - 100, MsgType: "text", Body: "Before context message"},
			{ChatJID: "912222222222@s.whatsapp.net", ID: "m2", SenderJID: "912222222222@s.whatsapp.net", SenderName: "Rahul Sharma", Timestamp: now - 50, MsgType: "text", Body: "Shipping release tonight!"},
			{ChatJID: "912222222222@s.whatsapp.net", ID: "m3", SenderJID: "912222222222@s.whatsapp.net", SenderName: "Rahul Sharma", Timestamp: now - 10, MsgType: "document", MediaCaption: "Release PDF", MediaFilename: "plan.pdf"},
			{ChatJID: "913333333333@s.whatsapp.net", ID: "n1", SenderJID: "913333333333@s.whatsapp.net", SenderName: "Rahul Nair", Timestamp: now - 80, MsgType: "text", Body: "Hey there"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Unambiguous full name & phone resolution.
	if exact, _ := d.ResolveChat("Rahul Sharma"); exact == nil || exact.JID != "912222222222@s.whatsapp.net" {
		t.Fatalf("expected Rahul Sharma exact match, got %+v", exact)
	}
	if exact, _ := d.ResolveChat("+91 33333 33333"); exact == nil || exact.JID != "913333333333@s.whatsapp.net" {
		t.Fatalf("expected phone match, got %+v", exact)
	}
	// Ambiguous name returns candidates.
	if exact, cands := d.ResolveChat("Rahul"); exact != nil || len(cands) != 2 {
		t.Fatalf("expected 2 ambiguous candidates for Rahul, got exact=%+v cands=%d", exact, len(cands))
	}

	if err := d.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true); err != nil {
		t.Fatal(err)
	}
	if !d.IsBlocked("999999@lid") {
		t.Fatal("expected blocked chat via @lid")
	}

	// Brief includes unreplied direct chats (excluding blocked) + recent media.
	brief, err := d.Brief(ctx, 24, false, 3, 15)
	if err != nil || len(brief.UnrepliedDirect) != 2 || len(brief.RecentMedia) != 1 {
		t.Fatalf("Brief unexpected: err=%v unreplied=%d media=%d", err, len(brief.UnrepliedDirect), len(brief.RecentMedia))
	}

	// Search with ContextMessages=1 returns both context_before and context_after.
	hits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "release", ContextMessages: 1, Limit: 10})
	if err != nil || len(hits) != 2 {
		t.Fatalf("expected 2 hits (m2 + m3 caption), got %d err=%v", len(hits), err)
	}
	// Find m2 hit (middle message) and confirm both before/after populated.
	var foundM2 bool
	for _, h := range hits {
		if h.Message.ID == "m2" {
			foundM2 = true
			if len(h.ContextBefore) != 1 || h.ContextBefore[0].ID != "m1" || len(h.ContextAfter) != 1 || h.ContextAfter[0].ID != "m3" {
				t.Fatalf("unexpected context window for m2: before=%+v after=%+v", h.ContextBefore, h.ContextAfter)
			}
		}
	}
	if !foundM2 {
		t.Fatal("missing m2 hit")
	}

	// GetMessage fetches a stored message by chat + ID (including via @lid) and preserves media_meta.
	if err := d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{{JID: "914444444444@s.whatsapp.net", Phone: "914444444444", FullName: "Chitra Accounts"}},
		Messages: []db.Message{{
			ChatJID: "120363000000@g.us", ID: "hist1",
			SenderJID: "914444444444@s.whatsapp.net", SenderName: "914444444444@s.whatsapp.net",
			Timestamp: now - 5, MsgType: "document", MediaFilename: "tally.pdf",
			MediaMeta: `{"direct_path":"/v/t62","media_type":"document"}`,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	gotMsg, err := d.GetMessage(ctx, "120363000000@g.us", "hist1")
	if err != nil || gotMsg == nil || gotMsg.SenderName != "Chitra Accounts" || gotMsg.MediaMeta == "" {
		t.Fatalf("GetMessage contact join / media_meta failed: msg=%+v err=%v", gotMsg, err)
	}
	thread, err := d.ReadThread(ctx, "120363000000@g.us", 10, 0, 0)
	if err != nil || len(thread) != 1 || thread[0].SenderName != "Chitra Accounts" {
		t.Fatalf("ReadThread contact join failed: %+v err=%v", thread, err)
	}
	lidMsg, err := d.GetMessage(ctx, "999999@lid", "s1")
	if err != nil || lidMsg == nil || lidMsg.SenderJID != "911111111111@s.whatsapp.net" {
		t.Fatalf("GetMessage via @lid failed: msg=%+v err=%v", lidMsg, err)
	}
	if missing, err := d.GetMessage(ctx, "912222222222@s.whatsapp.net", "does_not_exist"); err != nil || missing != nil {
		t.Fatalf("expected nil for missing message, got msg=%+v err=%v", missing, err)
	}
}

func BenchmarkUpsertBatch1000(b *testing.B) {
	ctx := context.Background()
	d, err := db.Open(b.TempDir() + "/bench.db")
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()

	msgs := make([]db.Message, 1000)
	baseTS := time.Now().Unix()
	for i := range msgs {
		msgs[i] = db.Message{
			ChatJID:    fmt.Sprintf("9190000%05d@s.whatsapp.net", i%25),
			ID:         fmt.Sprintf("id_%d", i),
			SenderJID:  "919000000001@s.whatsapp.net",
			SenderName: "Alice",
			Timestamp:  baseTS + int64(i),
			MsgType:    "text",
			Body:       "Benchmark message payload discussing release milestones and architecture cleanup",
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.UpsertBatch(ctx, db.Batch{Messages: msgs}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkResolveAndQuery(b *testing.B) {
	ctx := context.Background()
	d, err := db.Open(b.TempDir() + "/bench_q.db")
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()

	contacts := make([]db.Contact, 500)
	for i := range contacts {
		contacts[i] = db.Contact{
			JID:      fmt.Sprintf("9190000%05d@s.whatsapp.net", i),
			Phone:    fmt.Sprintf("9190000%05d", i),
			FullName: fmt.Sprintf("Contact Person %d", i),
		}
	}
	msgs := make([]db.Message, 2000)
	baseTS := time.Now().Unix()
	for i := range msgs {
		msgs[i] = db.Message{
			ChatJID:    fmt.Sprintf("9190000%05d@s.whatsapp.net", i%50),
			ID:         fmt.Sprintf("id_%d", i),
			SenderJID:  "919000000001@s.whatsapp.net",
			SenderName: "Contact Person 1",
			Timestamp:  baseTS + int64(i),
			MsgType:    "text",
			Body:       "Quarterly launch checklist and WhatsApp latency verification",
		}
	}
	if err := d.UpsertBatch(ctx, db.Batch{Contacts: contacts, Messages: msgs}); err != nil {
		b.Fatal(err)
	}

	b.Run("ResolveChat", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			exact, _ := d.ResolveChat("Contact Person 42")
			if exact == nil {
				b.Fatal("expected match")
			}
		}
	})
	b.Run("Brief", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := d.Brief(ctx, 24, false, 3, 15); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("FTS5WithContext", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := d.SearchMessages(ctx, db.SearchOptions{Query: "latency", ContextMessages: 1, Limit: 15}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
