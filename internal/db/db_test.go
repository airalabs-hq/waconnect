package db_test

import (
	"archive/zip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
	_ "modernc.org/sqlite"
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

	// Verify UpsertBatch contact-last ordering upgrades chat name over phone/push name,
	// and BackfillChatNames populates chats inserted before contacts exist.
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: "914444444444@s.whatsapp.net", Phone: "914444444444", Name: "914444444444", LastMessageAt: now - 5}},
		Contacts: []db.Contact{{
			JID: "914444444444@s.whatsapp.net", Phone: "914444444444", FullName: "Priya Menon",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if exact, _ := d.ResolveChat("Priya Menon"); exact == nil || exact.Name != "Priya Menon" {
		t.Fatalf("expected UpsertBatch contact-last backfill for Priya Menon, got %+v", exact)
	}
	ch, err := d.GetChat(ctx, "914444444444@s.whatsapp.net")
	if err != nil || ch == nil || ch.Name != "Priya Menon" {
		t.Fatalf("expected SQLite chat name upgraded to Priya Menon, got %+v (err=%v)", ch, err)
	}

	// Verify token-set, reordered, typo-tolerant resolution, and read-only disambiguation.
	if err := d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{{JID: "915555555555@s.whatsapp.net", Phone: "915555555555", FullName: "Anand (Work)"}},
		Messages: []db.Message{
			{ChatJID: "915555555555@s.whatsapp.net", ID: "w1", SenderJID: "915555555555@s.whatsapp.net", SenderName: "Anand (Work)", Timestamp: now - 4, MsgType: "text", Body: "Deployed the staging cluster successfully"},
			{ChatJID: "915555555555@s.whatsapp.net", ID: "w2", SenderJID: "915555555555@s.whatsapp.net", SenderName: "Anand (Work)", Timestamp: now - 3, MsgType: "document", MediaFilename: "invoice_nov.pdf", ReplyToID: "w1"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if exact, _ := d.ResolveChat("anand work"); exact == nil || exact.JID != "915555555555@s.whatsapp.net" {
		t.Fatalf("expected token-set match 'anand work', got %+v", exact)
	}
	if exact, _ := d.ResolveChat("Sharma Rahul"); exact == nil || exact.JID != "912222222222@s.whatsapp.net" {
		t.Fatalf("expected reordered token match 'Sharma Rahul', got %+v", exact)
	}
	if exact, _ := d.ResolveChat("Priay Menon"); exact == nil || exact.JID != "914444444444@s.whatsapp.net" {
		t.Fatalf("expected typo match 'Priay Menon', got %+v", exact)
	}
	if best, also := d.ResolveChatForRead("Rahul"); best == nil || len(also) != 1 {
		t.Fatalf("expected ResolveChatForRead to return best + 1 alternative, got best=%+v also=%d", best, len(also))
	}

	// Verify porter-stemmed FTS5 ('deploy' -> 'Deployed') and media_filename search ('invoice' -> invoice_nov.pdf).
	stemHits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "deploy", Limit: 5})
	if err != nil || len(stemHits) != 1 || stemHits[0].Message.ID != "w1" {
		t.Fatalf("expected stemmed FTS5 match for 'deploy', got %d hits (err=%v)", len(stemHits), err)
	}
	fnHits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "invoice", Limit: 5})
	if err != nil || len(fnHits) != 1 || fnHits[0].Message.ID != "w2" {
		t.Fatalf("expected media_filename FTS5 match for 'invoice', got %d hits (err=%v)", len(fnHits), err)
	}

	// Verify ReplyPreviews batch lookup.
	prevs := d.ReplyPreviews(ctx, "915555555555@s.whatsapp.net", []string{"w1"})
	if prevs["w1"] == "" || prevs["w1"] != "Deployed the staging cluster successfully" {
		t.Fatalf("unexpected ReplyPreviews: %+v", prevs)
	}

	// Verify streaming Export (md, json, jsonl, csv, txt) enforces firewall & OTP redaction.
	expDir := t.TempDir()
	for _, fm := range []string{"md", "json", "jsonl", "csv", "txt"} {
		res, err := d.Export(ctx, db.ExportOptions{Format: fm, OutputDir: expDir})
		if err != nil || res.MessageCount == 0 {
			t.Fatalf("Export(%s) failed: err=%v res=%+v", fm, err, res)
		}
		raw, err := os.ReadFile(res.Path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "Family secret details") {
			t.Fatalf("Export(%s) leaked blocked chat!", fm)
		}
	}

	// Verify GetMessage returns stored media download pointers + Update/Delete mutations.
	if err := d.UpsertMessage(ctx, db.Message{
		ChatJID: "915555555555@s.whatsapp.net", ID: "img1", SenderJID: "915555555555@s.whatsapp.net",
		Timestamp: now - 2, MsgType: "image", MediaCaption: "Diagram", MediaMime: "image/png",
		MediaDirectPath: "/v/t62/img", MediaKey: []byte{1, 2, 3}, MediaFileLength: 4096,
	}); err != nil {
		t.Fatal(err)
	}
	gotMsg, err := d.GetMessage(ctx, "915555555555@s.whatsapp.net", "img1")
	if err != nil || gotMsg == nil || gotMsg.MediaDirectPath != "/v/t62/img" || len(gotMsg.MediaKey) != 3 {
		t.Fatalf("GetMessage missing media pointers: %+v (err=%v)", gotMsg, err)
	}
	if err := d.UpdateMessageBody(ctx, "915555555555@s.whatsapp.net", "w1", "Edited staging deploy"); err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateMessageBody(ctx, "915555555555@s.whatsapp.net", "img1", "Updated diagram caption"); err != nil {
		t.Fatal(err)
	}
	if editedImg, err := d.GetMessage(ctx, "915555555555@s.whatsapp.net", "img1"); err != nil || editedImg == nil || editedImg.MediaCaption != "Updated diagram caption" || editedImg.Body != "" {
		t.Fatalf("expected image edit to update media_caption without polluting body, got %+v err=%v", editedImg, err)
	}
	if err := d.MarkMessageDeleted(ctx, "915555555555@s.whatsapp.net", "img1"); err != nil {
		t.Fatal(err)
	}
	if chAfterDel, err := d.GetChat(ctx, "915555555555@s.whatsapp.net"); err != nil || chAfterDel == nil || chAfterDel.LastMessageText != "[deleted]" {
		t.Fatalf("expected chat last_message_preview to refresh to [deleted], got %+v err=%v", chAfterDel, err)
	}
	if err := d.MarkMessageDeleted(ctx, "915555555555@s.whatsapp.net", "w1"); err != nil {
		t.Fatal(err)
	}

	// Verify O(1) in-memory group sender resolution (zero SQL JOIN), raw-JID clobber protection,
	// redacted phone placeholder backfill, and sender search by contact name.
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: "916666666666@s.whatsapp.net", Phone: "916666666666", Name: "+91∙∙∙∙∙∙∙∙66", LastMessageAt: now - 1},
		},
		Contacts: []db.Contact{
			{JID: "916666666666@s.whatsapp.net", Phone: "916666666666", PushName: "Chitra Push"},
			{JID: "917777777777@s.whatsapp.net", Phone: "917777777777", FullName: "Chitra Accounts"},
		},
		Messages: []db.Message{{
			ChatJID: "120363000000@g.us", ID: "hist1",
			SenderJID: "917777777777@s.whatsapp.net", SenderName: "917777777777@s.whatsapp.net",
			Timestamp: now - 1, MsgType: "document", MediaFilename: "tally.pdf",
			MediaDirectPath: "/v/t62/doc", MediaKey: []byte{9, 8, 7},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if chRedacted, err := d.GetChat(ctx, "916666666666@s.whatsapp.net"); err != nil || chRedacted == nil || chRedacted.Name != "Chitra Push" {
		t.Fatalf("expected redacted phone placeholder to be replaced with push name, got %+v err=%v", chRedacted, err)
	}
	grpMsg, err := d.GetMessage(ctx, "120363000000@g.us", "hist1")
	if err != nil || grpMsg == nil || grpMsg.SenderName != "Chitra Accounts" {
		t.Fatalf("GetMessage in-memory contact resolution failed: msg=%+v err=%v", grpMsg, err)
	}
	grpThread, err := d.ReadThread(ctx, "120363000000@g.us", 10, 0, 0)
	if err != nil || len(grpThread) != 1 || grpThread[0].SenderName != "Chitra Accounts" {
		t.Fatalf("ReadThread in-memory contact resolution failed: %+v err=%v", grpThread, err)
	}
	senderHits, err := d.SearchMessages(ctx, db.SearchOptions{Sender: "Chitra Accounts", Limit: 5})
	if err != nil || len(senderHits) != 1 || senderHits[0].Message.ID != "hist1" {
		t.Fatalf("SearchMessages by contact sender name failed: hits=%+v err=%v", senderHits, err)
	}

	// Verify SyncExternalFirewall picks up CLI block/unblock across separate DB handles immediately.
	dbPath := t.TempDir() + "/fw_sync.db"
	d1, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer d1.Close()
	d2, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	for i := 0; i < 5; i++ {
		_ = d1.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true)
		d2.SyncExternalFirewall(ctx)
		if !d2.IsBlocked("911111111111@s.whatsapp.net") {
			t.Fatalf("iter %d: expected d2 to observe external block via SyncExternalFirewall", i)
		}
		_ = d2.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", false)
		d1.SyncExternalFirewall(ctx)
		if d1.IsBlocked("911111111111@s.whatsapp.net") {
			t.Fatalf("iter %d: expected d1 to observe external unblock via SyncExternalFirewall", i)
		}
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

func TestPollsAndTallies(t *testing.T) {
	d, err := db.Open(t.TempDir() + "/polls.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ctx := context.Background()
	group := "120363000111@g.us"
	_ = d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "919876543210@s.whatsapp.net", Phone: "919876543210", FullName: "Rahul Sharma"},
			{JID: "919111222333@s.whatsapp.net", Phone: "919111222333", FullName: "Ananya Rao"},
		},
		Polls: []db.Poll{{
			ChatJID: group, MsgID: "poll_1", Question: "Lunch?",
			Options: []string{"Pizza", "Sushi", "Tacos"}, MaxChoices: 1,
			CreatorJID: "919876543210@s.whatsapp.net",
		}},
		PollVotes: []db.PollVote{
			{ChatJID: group, PollMsgID: "poll_1", VoterJID: "919999999999@s.whatsapp.net", VoterName: "Me", Selected: []string{"Pizza"}, UpdatedAt: 100},
			{ChatJID: group, PollMsgID: "poll_1", VoterJID: "919876543210@s.whatsapp.net", Selected: []string{"Pizza"}, UpdatedAt: 101},
			{ChatJID: group, PollMsgID: "poll_1", VoterJID: "919111222333@s.whatsapp.net", Selected: []string{"Sushi"}, UpdatedAt: 102},
		},
	})

	p, err := d.GetPoll(ctx, group, "poll_1")
	if err != nil || p == nil || p.Question != "Lunch?" || len(p.Options) != 3 {
		t.Fatalf("unexpected poll: %+v err=%v", p, err)
	}

	// Older stale vote update must NOT overwrite newer vote.
	_ = d.UpsertPollVote(ctx, db.PollVote{
		ChatJID: group, PollMsgID: "poll_1", VoterJID: "919111222333@s.whatsapp.net",
		Selected: []string{"Tacos"}, UpdatedAt: 99,
	})
	tallies := d.PollTallies(ctx, group, []string{"poll_1"})["poll_1"]
	if len(tallies) != 3 || tallies[0].Option != "Pizza" || tallies[0].Count != 2 || tallies[1].Option != "Sushi" || tallies[1].Count != 1 || tallies[2].Count != 0 {
		t.Fatalf("unexpected tallies: %+v", tallies)
	}
	if len(tallies[1].Voters) != 1 || tallies[1].Voters[0] != "Ananya Rao" {
		t.Fatalf("expected resolved voter name 'Ananya Rao', got %+v", tallies[1].Voters)
	}

	// Newer retraction (empty Selected) removes voter from count.
	_ = d.UpsertPollVote(ctx, db.PollVote{
		ChatJID: group, PollMsgID: "poll_1", VoterJID: "919111222333@s.whatsapp.net",
		Selected: nil, UpdatedAt: 105,
	})
	tallies2 := d.PollTallies(ctx, group, []string{"poll_1"})["poll_1"]
	if tallies2[1].Count != 0 || tallies2[0].Count != 2 {
		t.Fatalf("expected Sushi vote retracted, got %+v", tallies2)
	}
}

func TestStatusesFirewallAndOTPRedaction(t *testing.T) {
	d, err := db.Open(t.TempDir() + "/statuses.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ctx := context.Background()
	now := time.Now().Unix()
	_ = d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "919876543210@s.whatsapp.net", Phone: "919876543210", FullName: "Rahul Sharma"},
			{JID: "919111222333@s.whatsapp.net", Phone: "919111222333", FullName: "Private Contact"},
		},
	})
	_ = d.SetChatBlocked(ctx, "919111222333@s.whatsapp.net", true)
	_ = d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st1", SenderJID: "919876543210@s.whatsapp.net", Timestamp: now - 60,
		MsgType: "text", Body: "Launching v0.7 today! Verification code is 482910",
	})
	_ = d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st2", SenderJID: "919111222333@s.whatsapp.net", Timestamp: now - 30,
		MsgType: "text", Body: "Secret blocked status",
	})

	items, err := d.ListStatuses(ctx, "", now-3600, 20)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected 1 visible status (blocked hidden), got %d err=%v", len(items), err)
	}
	if items[0].SenderName != "Rahul Sharma" || !strings.Contains(items[0].Body, "[REDACTED_OTP]") {
		t.Fatalf("unexpected status item: %+v", items[0])
	}

	// Verify OldestMessage returns lowest timestamp anchor.
	_ = d.UpsertBatch(ctx, db.Batch{
		Messages: []db.Message{
			{ChatJID: "919876543210@s.whatsapp.net", ID: "m_new", Timestamp: now - 10, MsgType: "text", Body: "newer"},
			{ChatJID: "919876543210@s.whatsapp.net", ID: "m_old", Timestamp: now - 900, MsgType: "text", Body: "oldest"},
		},
	})
	oldest, err := d.OldestMessage(ctx, "919876543210@s.whatsapp.net")
	if err != nil || oldest == nil || oldest.ID != "m_old" {
		t.Fatalf("expected oldest m_old, got %+v err=%v", oldest, err)
	}
}

func TestScheduledMessagesAndParseFutureTime(t *testing.T) {
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	ts1, err := db.ParseFutureTime("30m", now)
	if err != nil || ts1 != now.Add(30*time.Minute).Unix() {
		t.Fatalf("ParseFutureTime(30m) = %d err=%v", ts1, err)
	}
	ts2, err := db.ParseFutureTime("tomorrow 09:00", now)
	if err != nil || ts2 != time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("ParseFutureTime(tomorrow 09:00) = %d err=%v", ts2, err)
	}
	if _, err := db.ParseFutureTime("2020-01-01 09:00", now); err == nil {
		t.Fatal("expected past timestamp to be rejected")
	}

	d, err := db.Open(t.TempDir() + "/sched.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()

	if err := d.CreateScheduledMessage(ctx, db.ScheduledMessage{
		ID: "sched_1", ChatJID: "919876543210@s.whatsapp.net", ChatName: "Rahul",
		Body: "Reminder!", SendAt: now.Add(5 * time.Minute).Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	dueEarly, _ := d.DueScheduledMessages(ctx, now.Unix())
	if len(dueEarly) != 0 {
		t.Fatalf("expected 0 due before send_at, got %d", len(dueEarly))
	}
	dueNow, _ := d.DueScheduledMessages(ctx, now.Add(6*time.Minute).Unix())
	if len(dueNow) != 1 || dueNow[0].ID != "sched_1" {
		t.Fatalf("expected 1 due job, got %+v", dueNow)
	}
	ok, err := d.CancelScheduledMessage(ctx, "sched_1")
	if err != nil || !ok {
		t.Fatalf("cancel failed: ok=%v err=%v", ok, err)
	}
	dueAfterCancel, _ := d.DueScheduledMessages(ctx, now.Add(6*time.Minute).Unix())
	if len(dueAfterCancel) != 0 {
		t.Fatalf("expected 0 due after cancel, got %d", len(dueAfterCancel))
	}
}

func TestAutoReplyRulesCRUD(t *testing.T) {
	d, err := db.Open(t.TempDir() + "/ar.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()

	if err := d.CreateAutoReplyRule(ctx, db.AutoReplyRule{
		ID: "ar_1", Name: "Away", MatchText: "urgent", ReplyBody: "In a meeting, back soon",
		DMOnly: true, CooldownSec: 10, Enabled: true, // min clamped to 30s
	}); err != nil {
		t.Fatal(err)
	}
	rules, err := d.ListAutoReplyRules(ctx, true)
	if err != nil || len(rules) != 1 || rules[0].CooldownSec != 30 {
		t.Fatalf("unexpected rules: %+v err=%v", rules, err)
	}
	ok, err := d.SetAutoReplyEnabled(ctx, "ar_1", false)
	if err != nil || !ok {
		t.Fatalf("disable failed: ok=%v err=%v", ok, err)
	}
	enabledOnly, _ := d.ListAutoReplyRules(ctx, true)
	if len(enabledOnly) != 0 {
		t.Fatalf("expected 0 enabled rules, got %d", len(enabledOnly))
	}
	ok, err = d.DeleteAutoReplyRule(ctx, "ar_1")
	if err != nil || !ok {
		t.Fatalf("delete failed: ok=%v err=%v", ok, err)
	}
	all, _ := d.ListAutoReplyRules(ctx, false)
	if len(all) != 0 {
		t.Fatalf("expected 0 rules after delete, got %d", len(all))
	}
}

func TestV8RichFiltersReceiptsAndChatCleanup(t *testing.T) {
	d, err := db.Open(t.TempDir() + "/v8.db")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	now := time.Now().Unix()

	if err := d.UpsertBatch(ctx, db.Batch{
		Contacts: []db.Contact{
			{JID: "918888000001@s.whatsapp.net", Phone: "918888000001", BusinessName: "Swiggy"},
		},
		Chats: []db.Chat{
			{JID: "918888000001@s.whatsapp.net", Name: "Swiggy", Phone: "918888000001", UnreadCount: 3, LastMessageAt: 0},
			{JID: "918888000002@s.whatsapp.net", Name: "Pinned Friend", Phone: "918888000002", Pinned: true, LastMessageAt: now - 10},
			{JID: "918888000003@s.whatsapp.net", Name: "Muted Arch", Phone: "918888000003", Archived: true, MutedUntil: -1, LastMessageAt: now - 20},
		},
		Messages: []db.Message{
			{ChatJID: "918888000002@s.whatsapp.net", ID: "m_out", SenderJID: "me", FromMe: true, Timestamp: now - 10, MsgType: "text", Body: "Hey, check this out"},
			{ChatJID: "918888000002@s.whatsapp.net", ID: "m_in", SenderJID: "918888000002@s.whatsapp.net", SenderName: "Pinned Friend", FromMe: false, Timestamp: now - 5, MsgType: "text", Body: "Got it, thanks!"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. OnlyUnread surfaces 0-timestamp business chats; OnlyBusiness finds Swiggy.
	unread, total, err := d.ListChatsPage(ctx, db.ListFilter{OnlyUnread: true, OnlyNonEmpty: true, Limit: 20})
	if err != nil || total != 1 || len(unread) != 1 || unread[0].JID != "918888000001@s.whatsapp.net" {
		t.Fatalf("expected Swiggy in OnlyUnread, got total=%d chats=%+v err=%v", total, unread, err)
	}
	biz, _, err := d.ListChatsPage(ctx, db.ListFilter{OnlyBusiness: true, Limit: 20})
	if err != nil || len(biz) != 1 || !biz[0].IsBusiness {
		t.Fatalf("expected Swiggy in OnlyBusiness, got %+v err=%v", biz, err)
	}

	// 2. Pinned, Muted, Archived, IncludeEmpty, and Offset pagination.
	pinned, _, _ := d.ListChatsPage(ctx, db.ListFilter{OnlyPinned: true, Limit: 20})
	if len(pinned) != 1 || pinned[0].JID != "918888000002@s.whatsapp.net" {
		t.Fatalf("expected Pinned Friend, got %+v", pinned)
	}
	muted, _, _ := d.ListChatsPage(ctx, db.ListFilter{OnlyMuted: true, Limit: 20})
	if len(muted) != 1 || muted[0].JID != "918888000003@s.whatsapp.net" {
		t.Fatalf("expected Muted Arch, got %+v", muted)
	}
	archTrue := true
	archived, _, _ := d.ListChatsPage(ctx, db.ListFilter{Archived: &archTrue, Limit: 20})
	if len(archived) != 1 || archived[0].JID != "918888000003@s.whatsapp.net" {
		t.Fatalf("expected Archived chat, got %+v", archived)
	}
	page2, allTotal, _ := d.ListChatsPage(ctx, db.ListFilter{OnlyNonEmpty: false, Offset: 1, Limit: 1})
	if allTotal != 3 || len(page2) != 1 {
		t.Fatalf("expected offset pagination 1 of 3, got total=%d len=%d", allTotal, len(page2))
	}

	// 3. Monotonic receipt progression (sent -> read -> delivered ignored -> played).
	if err := d.UpdateReceiptStatus(ctx, "918888000002@s.whatsapp.net", []string{"m_out"}, "read"); err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateReceiptStatus(ctx, "918888000002@s.whatsapp.net", []string{"m_out"}, "delivered"); err != nil {
		t.Fatal(err)
	}
	gotMsg, _ := d.GetMessage(ctx, "918888000002@s.whatsapp.net", "m_out")
	if gotMsg == nil || gotMsg.ReceiptStatus != "read" {
		t.Fatalf("expected monotonic receipt_status='read', got %+v", gotMsg)
	}

	// 4. Starred & FromMe search filters.
	if err := d.SetMessageStarred(ctx, "918888000002@s.whatsapp.net", "m_in", true); err != nil {
		t.Fatal(err)
	}
	starredHits, err := d.SearchMessages(ctx, db.SearchOptions{StarredOnly: true, Limit: 10})
	if err != nil || len(starredHits) != 1 || starredHits[0].Message.ID != "m_in" || !starredHits[0].Message.Starred {
		t.Fatalf("expected 1 starred hit m_in, got %+v err=%v", starredHits, err)
	}
	fromMeTrue := true
	outHits, err := d.SearchMessages(ctx, db.SearchOptions{FromMe: &fromMeTrue, Limit: 10})
	if err != nil || len(outHits) != 1 || outHits[0].Message.ID != "m_out" {
		t.Fatalf("expected 1 from_me hit m_out, got %+v err=%v", outHits, err)
	}

	// 5. ClearChatLocal keeps chat row with 0 messages; DeleteChatLocal removes chat row.
	if err := d.ClearChatLocal(ctx, "918888000002@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}
	if msgs, _ := d.ReadThread(ctx, "918888000002@s.whatsapp.net", 10, 0, 0); len(msgs) != 0 {
		t.Fatalf("expected 0 messages after ClearChatLocal, got %d", len(msgs))
	}
	if ch, _ := d.GetChat(ctx, "918888000002@s.whatsapp.net"); ch == nil {
		t.Fatal("expected chat row preserved after ClearChatLocal")
	}
	if err := d.DeleteChatLocal(ctx, "918888000002@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}
	if ch, _ := d.GetChat(ctx, "918888000002@s.whatsapp.net"); ch != nil {
		t.Fatalf("expected chat removed after DeleteChatLocal, got %+v", ch)
	}
}

func TestV10ReactionsLabelsStatusDeleteAndExportFilters(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	now := time.Now().Unix()
	chatVIP := "919900000001@s.whatsapp.net"
	chatReg := "919900000002@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: chatVIP, Name: "VIP Client", Phone: "919900000001", LastMessageAt: now - 5},
			{JID: chatReg, Name: "Regular Chat", Phone: "919900000002", LastMessageAt: now - 10},
		},
		Messages: []db.Message{
			{ChatJID: chatVIP, ID: "m1", SenderJID: chatVIP, SenderName: "VIP Client", Timestamp: now - 30, MsgType: "text", Body: "First note", Starred: true},
			{ChatJID: chatVIP, ID: "m2", SenderJID: "me", SenderName: "Me", FromMe: true, Timestamp: now - 20, MsgType: "text", Body: "Confirmed", ReceiptStatus: "read", Starred: true},
			{ChatJID: chatVIP, ID: "m3", SenderJID: chatVIP, SenderName: "VIP Client", Timestamp: now - 5, MsgType: "image", MediaCaption: "Invoice photo", MediaMime: "image/jpeg"},
			{ChatJID: chatReg, ID: "r1", SenderJID: chatReg, SenderName: "Regular Chat", Timestamp: now - 10, MsgType: "text", Body: "Hello there"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Reactions upsert, overwrite, tally, and removal.
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: chatVIP, TargetMsgID: "m1", SenderJID: "u1@s.whatsapp.net", SenderName: "Alice", Emoji: "👍", Timestamp: now})
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: chatVIP, TargetMsgID: "m1", SenderJID: "u2@s.whatsapp.net", SenderName: "Bob", Emoji: "👍", Timestamp: now + 1})
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: chatVIP, TargetMsgID: "m1", SenderJID: "u3@s.whatsapp.net", SenderName: "Cara", Emoji: "❤️", Timestamp: now + 2})
	tallies := d.ReactionsForMessages(ctx, chatVIP, []string{"m1", "m2"})
	if len(tallies["m1"]) != 2 || tallies["m1"][0].Emoji != "👍" || tallies["m1"][0].Count != 2 || tallies["m1"][1].Emoji != "❤️" {
		t.Fatalf("unexpected reaction tallies: %+v", tallies)
	}
	// Remove u2's reaction by sending empty emoji.
	_ = d.UpsertReaction(ctx, db.Reaction{ChatJID: chatVIP, TargetMsgID: "m1", SenderJID: "u2@s.whatsapp.net", Emoji: ""})
	tallies = d.ReactionsForMessages(ctx, chatVIP, []string{"m1"})
	if len(tallies["m1"]) != 2 || tallies["m1"][0].Count != 1 {
		t.Fatalf("expected reaction removal to decrement tally, got %+v", tallies)
	}

	// 2. DeleteMessageLocal removes message and updates chat preview to previous message.
	if err := d.DeleteMessageLocal(ctx, chatVIP, "m3"); err != nil {
		t.Fatal(err)
	}
	if m, _ := d.GetMessage(ctx, chatVIP, "m3"); m != nil {
		t.Fatalf("expected m3 deleted, got %+v", m)
	}
	if ch, _ := d.GetChat(ctx, chatVIP); ch == nil || ch.LastMessageText != "Confirmed" || !ch.LastMessageFromMe {
		t.Fatalf("expected chat preview refreshed to m2 ('Confirmed', fromMe=true), got %+v", ch)
	}

	// 3. Labels CRUD, chat association, and ListChatsPage(Label=...) filter.
	if err := d.UpsertLabel(ctx, db.Label{ID: "lbl_1", Name: "VIP Customers", Color: 3}); err != nil {
		t.Fatal(err)
	}
	if err := d.SetLabelAssociation(ctx, "lbl_1", chatVIP, "", true); err != nil {
		t.Fatal(err)
	}
	if err := d.SetLabelAssociation(ctx, "lbl_1", chatVIP, "m1", true); err != nil {
		t.Fatal(err)
	}
	labels, err := d.ListLabels(ctx)
	if err != nil || len(labels) != 1 || labels[0].ChatCount != 1 || labels[0].Name != "VIP Customers" {
		t.Fatalf("unexpected ListLabels: %+v err=%v", labels, err)
	}
	if rid, rname, lErr := d.ResolveLabelID(ctx, "vip customers"); lErr != nil || rid != "lbl_1" || rname != "VIP Customers" {
		t.Fatalf("ResolveLabelID by name failed: id=%q name=%q err=%v", rid, rname, lErr)
	}
	lblChats, lblTotal, err := d.ListChatsPage(ctx, db.ListFilter{Label: "VIP Customers", Limit: 20})
	if err != nil || lblTotal != 1 || len(lblChats) != 1 || lblChats[0].JID != chatVIP {
		t.Fatalf("ListChatsPage(Label) failed: total=%d chats=%+v err=%v", lblTotal, lblChats, err)
	}

	// 4. Status GetStatus (with media pointers) & DeleteStatusLocal.
	if err := d.UpsertStatus(ctx, db.StatusUpdate{
		ID: "st_media_1", SenderJID: chatVIP, SenderName: "VIP Client", Timestamp: now,
		MsgType: "image", MediaCaption: "Launch", MediaMime: "image/jpeg",
		MediaDirectPath: "/v/t62/test", MediaKey: []byte{1, 2, 3}, MediaFileLength: 420,
	}); err != nil {
		t.Fatal(err)
	}
	st, err := d.GetStatus(ctx, "st_media_1")
	if err != nil || st == nil || st.MediaDirectPath != "/v/t62/test" || len(st.MediaKey) != 3 {
		t.Fatalf("GetStatus failed: %+v err=%v", st, err)
	}
	if err := d.DeleteStatusLocal(ctx, "st_media_1"); err != nil {
		t.Fatal(err)
	}
	if st2, _ := d.GetStatus(ctx, "st_media_1"); st2 != nil {
		t.Fatalf("expected status deleted, got %+v", st2)
	}

	// 5. Export with StarredOnly, MsgType, and starred/receipt_status output across CSV & MD.
	expDir := t.TempDir()
	csvRes, err := d.Export(ctx, db.ExportOptions{
		Format: "csv", StarredOnly: true, MsgType: "text", OutputDir: expDir,
	})
	if err != nil || csvRes.MessageCount != 2 {
		t.Fatalf("CSV export starred_only failed: res=%+v err=%v", csvRes, err)
	}
	csvBytes, _ := os.ReadFile(csvRes.Path)
	csvStr := string(csvBytes)
	if !strings.Contains(csvStr, "starred,receipt_status") || !strings.Contains(csvStr, ",true,read") {
		t.Fatalf("expected starred and receipt_status columns in CSV, got:\n%s", csvStr)
	}

	mdRes, err := d.Export(ctx, db.ExportOptions{
		ChatJIDs: []string{chatVIP}, Format: "md", StarredOnly: true, OutputDir: expDir,
	})
	if err != nil || mdRes.MessageCount != 2 {
		t.Fatalf("MD export starred_only failed: res=%+v err=%v", mdRes, err)
	}
	mdBytes, _ := os.ReadFile(mdRes.Path)
	mdStr := string(mdBytes)
	if !strings.Contains(mdStr, "★") || !strings.Contains(mdStr, "[read]") {
		t.Fatalf("expected star and receipt_status markers in MD export, got:\n%s", mdStr)
	}
}

func TestFirewallCanonicalizationAndCanceledSyncSafety(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := dir + "/waconnect.db"
	d1, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d1.Close() }()
	d2, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d2.Close() }()

	if err := d1.UpsertLID(ctx, "99887766@lid", "911111111111@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}
	if err := d1.SetChatBlocked(ctx, "911111111111@s.whatsapp.net", true); err != nil {
		t.Fatal(err)
	}

	// AD-stripped, uppercase, raw-phone, and @lid variants must ALL be blocked.
	for _, variant := range []string{
		"911111111111@s.whatsapp.net",
		"911111111111:0@s.whatsapp.net",
		"911111111111:12@S.WHATSAPP.NET",
		"911111111111",
		"+91 11111 11111",
		"99887766@lid",
		"99887766:0@LID",
	} {
		if !d1.IsBlocked(variant) {
			t.Fatalf("expected variant %q to be blocked by privacy firewall", variant)
		}
	}

	// SyncExternalFirewall called with an already-canceled request context MUST still sync
	// reliably and MUST NOT wipe out blocked chats.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	d2.SyncExternalFirewall(canceledCtx)
	if !d2.IsBlocked("911111111111@s.whatsapp.net") {
		t.Fatal("SyncExternalFirewall with canceled request context failed to preserve blocked chat")
	}
}

func TestArchivedPreservationAndLiveUnreadIncrement(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	grp := "120363999001@g.us"
	now := time.Now().Unix()
	// Archive the group.
	if err := d.UpsertChats(ctx, []db.Chat{{JID: grp, Name: "Archived Squad", IsGroup: true, Archived: true, UnreadCount: 0}}); err != nil {
		t.Fatal(err)
	}
	// Simulate syncGroups on reconnect (zero-value Archived=false, ArchivedSet=false) -> MUST preserve Archived=true!
	if err := d.UpsertChats(ctx, []db.Chat{{JID: grp, Name: "Archived Squad", IsGroup: true, UnreadCount: -1}}); err != nil {
		t.Fatal(err)
	}
	if ch, _ := d.GetChat(ctx, grp); ch == nil || !ch.Archived {
		t.Fatalf("expected Archived=true preserved across syncGroups, got %+v", ch)
	}
	// Explicitly unarchiving with ArchivedSet=true clears Archived.
	if err := d.UpsertChats(ctx, []db.Chat{{JID: grp, Archived: false, ArchivedSet: true, UnreadCount: -1}}); err != nil {
		t.Fatal(err)
	}
	if ch, _ := d.GetChat(ctx, grp); ch == nil || ch.Archived {
		t.Fatalf("expected Archived=false when ArchivedSet=true, got %+v", ch)
	}

	// Live incoming messages increment unread_count; outgoing resets to 0.
	dm := "919800001122@s.whatsapp.net"
	_ = d.UpsertBatch(ctx, db.Batch{
		IncrementUnread: true,
		Messages:        []db.Message{{ChatJID: dm, ID: "in1", SenderJID: dm, SenderName: "Sam", Timestamp: now - 10, MsgType: "text", Body: "Hey"}},
	})
	_ = d.UpsertBatch(ctx, db.Batch{
		IncrementUnread: true,
		Messages:        []db.Message{{ChatJID: dm, ID: "in2", SenderJID: dm, SenderName: "Sam", Timestamp: now - 5, MsgType: "text", Body: "You there?"}},
	})
	if ch, _ := d.GetChat(ctx, dm); ch == nil || ch.UnreadCount != 2 {
		t.Fatalf("expected UnreadCount=2 after 2 live incoming messages, got %+v", ch)
	}
	_ = d.UpsertBatch(ctx, db.Batch{
		IncrementUnread: true,
		Messages:        []db.Message{{ChatJID: dm, ID: "out1", SenderJID: "me", FromMe: true, Timestamp: now, MsgType: "text", Body: "Yep!"}},
	})
	if ch, _ := d.GetChat(ctx, dm); ch == nil || ch.UnreadCount != 0 {
		t.Fatalf("expected UnreadCount=0 after outgoing reply, got %+v", ch)
	}
}

func TestV11ParityPinKeepEventsContactsAndCallRecordings(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	now := time.Now().Unix()
	chat := "919876001122@s.whatsapp.net"
	blocked := "919876009999@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: chat, Name: "Anand", Phone: "919876001122", LastMessageAt: now},
			{JID: blocked, Name: "Hidden", Phone: "919876009999", LastMessageAt: now},
		},
		Contacts: []db.Contact{
			{JID: chat, Phone: "919876001122", FullName: "Anand Kumar"},
			{JID: blocked, Phone: "919876009999", FullName: "Hidden Contact"},
		},
		Messages: []db.Message{
			{ChatJID: chat, ID: "ev1", SenderJID: chat, SenderName: "Anand", Timestamp: now - 10, MsgType: "event", Body: "[Event: Launch Party | 2026-12-10 18:00 UTC]"},
			{ChatJID: chat, ID: "m1", SenderJID: chat, SenderName: "Anand", Timestamp: now - 5, MsgType: "image", MediaDirectPath: "/old/path", MediaKey: []byte{9, 8, 7}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	_ = d.SetChatBlocked(ctx, blocked, true)

	// 1. Pin & keep flags + direct_path refresh roundtrip through GetMessage & ReadThread.
	pinExp := now + 7*24*3600
	if err := d.SetMessagePinned(ctx, chat, "ev1", pinExp); err != nil {
		t.Fatal(err)
	}
	if err := d.SetMessageKept(ctx, chat, "m1", true); err != nil {
		t.Fatal(err)
	}
	if err := d.UpdateMessageMediaDirectPath(ctx, chat, "m1", "/new/refreshed/path"); err != nil {
		t.Fatal(err)
	}
	gotEv, err := d.GetMessage(ctx, chat, "ev1")
	if err != nil || gotEv == nil || gotEv.PinnedUntil != pinExp {
		t.Fatalf("expected PinnedUntil=%d, got %+v err=%v", pinExp, gotEv, err)
	}
	gotM1, err := d.GetMessage(ctx, chat, "m1")
	if err != nil || gotM1 == nil || !gotM1.Kept || gotM1.MediaDirectPath != "/new/refreshed/path" {
		t.Fatalf("expected Kept=true & refreshed direct path, got %+v err=%v", gotM1, err)
	}
	thread, err := d.ReadThread(ctx, chat, 10, 0, 0)
	if err != nil || len(thread) != 2 || thread[0].PinnedUntil != pinExp || !thread[1].Kept {
		t.Fatalf("ReadThread did not preserve pinned_until/kept: %+v err=%v", thread, err)
	}

	// 2. Event RSVP tallies.
	_ = d.UpsertEventResponse(ctx, db.EventResponse{ChatJID: chat, EventMsgID: "ev1", SenderJID: chat, SenderName: "Anand", Response: "going", Timestamp: now})
	_ = d.UpsertEventResponse(ctx, db.EventResponse{ChatJID: chat, EventMsgID: "ev1", SenderJID: "u2@s.whatsapp.net", SenderName: "Priya", Response: "maybe", Timestamp: now + 1})
	tallies := d.EventTallies(ctx, chat, []string{"ev1"})
	if len(tallies["ev1"]) != 2 || tallies["ev1"][0].Response != "going" || tallies["ev1"][0].Count != 1 || tallies["ev1"][1].Response != "maybe" {
		t.Fatalf("unexpected EventTallies: %+v", tallies)
	}

	// 3. Contacts list respects privacy firewall + DeleteContactLocal.
	cts := d.ListContacts(ctx, "", 50)
	if len(cts) != 1 || cts[0].JID != chat {
		t.Fatalf("expected only unblocked contact in ListContacts, got %+v", cts)
	}
	if err := d.DeleteContactLocal(ctx, chat); err != nil {
		t.Fatal(err)
	}
	if len(d.ListContacts(ctx, "", 50)) != 0 {
		t.Fatal("expected 0 contacts after DeleteContactLocal")
	}

	// 4. Call recordings CRUD + privacy firewall + OTP redaction.
	_ = d.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "call_ok", ChatJID: chat, ChatName: "Anand", Direction: "outbound", MediaType: "voice",
		StartedAt: now - 30, EndedAt: now, DurationSec: 30, AudioPath: "/tmp/call_ok.wav", Status: "ended",
	})
	_ = d.UpsertCallRecording(ctx, db.CallRecording{
		CallID: "call_blk", ChatJID: blocked, Direction: "inbound", MediaType: "video", StartedAt: now, Status: "ended",
	})
	_ = d.UpdateCallRecordingTranscript(ctx, "call_ok", "Your verification OTP is 849201 please confirm")
	rec, err := d.GetCallRecording(ctx, "call_ok")
	if err != nil || rec == nil || !strings.Contains(rec.Transcript, "[REDACTED_OTP]") {
		t.Fatalf("expected OTP-redacted recording, got %+v err=%v", rec, err)
	}
	if recBlk, _ := d.GetCallRecording(ctx, "call_blk"); recBlk != nil {
		t.Fatalf("blocked call recording leaked via GetCallRecording: %+v", recBlk)
	}
	list, err := d.ListCallRecordings(ctx, "", 20)
	if err != nil || len(list) != 1 || list[0].CallID != "call_ok" {
		t.Fatalf("expected only 1 visible call recording, got %+v err=%v", list, err)
	}
}

func TestV12FirewallPersistencePaginationDuplicateUnreadAndLikeFallback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := dir + "/waconnect.db"
	d, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().Unix()
	allowed := "919800001001@s.whatsapp.net"
	blocked := "919800009999@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: allowed, Name: "Allowed Peer", Phone: "919800001001", LastMessageAt: now - 100},
			{JID: blocked, Name: "Secret Peer", Phone: "919800009999", LastMessageAt: now},
		},
		Messages: []db.Message{
			{ChatJID: allowed, ID: "ok_1", SenderJID: allowed, SenderName: "Allowed Peer", Timestamp: now - 100, MsgType: "text", Body: "project alpha roadmap"},
			{ChatJID: blocked, ID: "blk_0", SenderJID: blocked, SenderName: "Secret Peer", Timestamp: now - 50, MsgType: "text", Body: "secret alpha"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChatBlocked(ctx, blocked, true); err != nil {
		t.Fatal(err)
	}
	// Schedule a pending message and an auto-reply rule for the blocked chat, then delete chat locally.
	_ = d.CreateScheduledMessage(ctx, db.ScheduledMessage{ID: "sch_blk", ChatJID: blocked, Body: "hi", SendAt: now + 3600})
	_ = d.CreateAutoReplyRule(ctx, db.AutoReplyRule{ID: "ar_blk", ChatJID: blocked, MatchText: "hi", ReplyBody: "bye", Enabled: true})

	if err := d.DeleteChatLocal(ctx, blocked); err != nil {
		t.Fatal(err)
	}
	// Firewall block MUST survive DeleteChatLocal, AND pending scheduled/auto-reply rows must be cleaned up.
	if !d.IsBlocked(blocked) {
		t.Fatal("expected blocked chat to remain blocked after DeleteChatLocal")
	}
	bList, err := d.BlockedChats(ctx)
	if err != nil || len(bList) != 1 || bList[0].JID != blocked {
		t.Fatalf("expected deleted blocked chat still in BlockedChats, got %+v err=%v", bList, err)
	}
	if scheds, _ := d.ListScheduledMessages(ctx, "pending", 20); len(scheds) != 0 {
		t.Fatalf("expected pending scheduled messages deleted with chat, got %+v", scheds)
	}
	if rules, _ := d.ListAutoReplyRules(ctx, false); len(rules) != 0 {
		t.Fatalf("expected chat auto-reply rules deleted with chat, got %+v", rules)
	}

	// Re-inserting 30 newer messages/statuses/call recordings for the blocked chat must keep it blocked
	// AND must NOT truncate pagination for allowed chats!
	var floodMsgs []db.Message
	for i := 0; i < 30; i++ {
		ts := now + int64(i)
		floodMsgs = append(floodMsgs, db.Message{
			ChatJID: blocked, ID: fmt.Sprintf("flood_%d", i), SenderJID: blocked, Timestamp: ts,
			MsgType: "text", Body: "project alpha secret flood",
		})
		_ = d.UpsertStatus(ctx, db.StatusUpdate{ID: fmt.Sprintf("st_blk_%d", i), SenderJID: blocked, Timestamp: ts, MsgType: "text", Body: "blocked story"})
		_ = d.UpsertCallRecording(ctx, db.CallRecording{CallID: fmt.Sprintf("cr_blk_%d", i), ChatJID: blocked, Direction: "inbound", StartedAt: ts, Status: "ended"})
	}
	if err := d.UpsertBatch(ctx, db.Batch{Messages: floodMsgs}); err != nil {
		t.Fatal(err)
	}
	_ = d.UpsertStatus(ctx, db.StatusUpdate{ID: "st_ok", SenderJID: allowed, Timestamp: now - 100, MsgType: "text", Body: "visible story"})
	_ = d.UpsertCallRecording(ctx, db.CallRecording{CallID: "cr_ok", ChatJID: allowed, Direction: "outbound", StartedAt: now - 100, Status: "ended"})

	if !d.IsBlocked(blocked) {
		t.Fatal("expected blocked chat to stay blocked after new messages arrive")
	}
	if ch, _ := d.GetChat(ctx, blocked); ch == nil || !ch.Blocked {
		t.Fatalf("expected re-created chats row to retain blocked=1 in SQLite, got %+v", ch)
	}
	if hits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "alpha", Limit: 5}); err != nil || len(hits) != 1 || hits[0].Message.ID != "ok_1" {
		t.Fatalf("blocked flood truncated SearchMessages: hits=%+v err=%v", hits, err)
	}
	if sts, err := d.ListStatuses(ctx, "", 0, 5); err != nil || len(sts) != 1 || sts[0].ID != "st_ok" {
		t.Fatalf("blocked flood truncated ListStatuses: sts=%+v err=%v", sts, err)
	}
	if recs, err := d.ListCallRecordings(ctx, "", 5); err != nil || len(recs) != 1 || recs[0].CallID != "cr_ok" {
		t.Fatalf("blocked flood truncated ListCallRecordings: recs=%+v err=%v", recs, err)
	}
	// Empty/blocked ListCallRecordings returns non-nil slice.
	if emptyRecs, err := d.ListCallRecordings(ctx, blocked, 5); err != nil || emptyRecs == nil || len(emptyRecs) != 0 {
		t.Fatalf("expected non-nil empty slice for blocked ListCallRecordings, got %#v err=%v", emptyRecs, err)
	}

	// Duplicate incoming message delivery with IncrementUnread=true MUST NOT double-count unread_count.
	dupMsg := db.Message{ChatJID: allowed, ID: "dup_1", SenderJID: allowed, Timestamp: now + 10, MsgType: "text", Body: "hello once"}
	_ = d.UpsertBatch(ctx, db.Batch{IncrementUnread: true, Messages: []db.Message{dupMsg}})
	_ = d.UpsertBatch(ctx, db.Batch{IncrementUnread: true, Messages: []db.Message{dupMsg}})
	if ch, _ := d.GetChat(ctx, allowed); ch == nil || ch.UnreadCount != 1 {
		t.Fatalf("expected UnreadCount=1 on redelivered message, got %+v", ch)
	}

	// Verify LID-aliased contact is hidden from ListContacts.
	_ = d.UpsertLID(ctx, "777666@lid", blocked)
	_ = d.UpsertContact(ctx, db.Contact{JID: "777666@lid", LID: "777666@lid", FullName: "Aliased Secret"})
	if cts := d.ListContacts(ctx, "Aliased", 10); len(cts) != 0 {
		t.Fatalf("expected LID-blocked contact hidden from ListContacts, got %+v", cts)
	}

	// Re-open DB from disk and verify block survives restart.
	_ = d.Close()
	d2, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d2.Close() }()
	if !d2.IsBlocked(blocked) {
		t.Fatal("expected blocked chat to survive DB reopen")
	}

	// Verify SearchMessages LIKE fallback scans all 17 columns including pinned_until & kept without error.
	_ = d2.SetMessagePinned(ctx, allowed, "ok_1", now+3600)
	_ = d2.SetMessageKept(ctx, allowed, "ok_1", true)
	rawDB, err := sql.Open("sqlite", db.DSN(dbPath, false))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = rawDB.Exec(`DROP TABLE IF EXISTS messages_fts;`)
	_ = rawDB.Close()

	fbHits, err := d2.SearchMessages(ctx, db.SearchOptions{Query: "roadmap", Limit: 5})
	if err != nil || len(fbHits) != 1 || fbHits[0].Message.ID != "ok_1" || !fbHits[0].Message.Kept || fbHits[0].Message.PinnedUntil != now+3600 {
		t.Fatalf("SearchMessages LIKE fallback failed: hits=%+v err=%v", fbHits, err)
	}
}

func TestLabelsAndResolveContactFirewallAndBusinessPersistence(t *testing.T) {
	ctx := context.Background()
	dbPath := t.TempDir() + "/waconnect.db"
	d, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()

	okJID := "919800112233@s.whatsapp.net"
	blkJID := "919800998877@s.whatsapp.net"
	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: okJID, Name: "Visible Corp", Phone: "919800112233", LastMessageAt: now},
			{JID: blkJID, Name: "Hidden Corp", Phone: "919800998877", LastMessageAt: now},
		},
		Contacts: []db.Contact{
			{JID: okJID, Phone: "919800112233", FullName: "Visible Corp", BusinessName: "Visible Corp Pvt Ltd"},
		},
	})
	_ = d.SetChatBlocked(ctx, blkJID, true)

	// 1. ListLabels MUST NOT count blocked chats or raw @lid label associations whose lid_map resolves to a blocked chat.
	_ = d.UpsertLabel(ctx, db.Label{ID: "1", Name: "VIP"})
	_ = d.SetLabelAssociation(ctx, "1", okJID, "", true)
	_ = d.SetLabelAssociation(ctx, "1", blkJID, "", true)
	// Insert raw @lid association BEFORE UpsertLID so label_associations stores the literal @lid row!
	_ = d.SetLabelAssociation(ctx, "1", "555444@lid", "", true)
	_ = d.UpsertLID(ctx, "555444@lid", blkJID)
	lbls, err := d.ListLabels(ctx)
	if err != nil || len(lbls) != 1 || lbls[0].ChatCount != 1 {
		t.Fatalf("expected ListLabels ChatCount=1 (excluding blocked & LID alias), got %+v err=%v", lbls, err)
	}

	// 2. ResolveContact MUST NOT be truncated by a flood of blocked contacts AND must hide LID-blocked contacts.
	for i := 0; i < 20; i++ {
		bj := fmt.Sprintf("91990000%04d@s.whatsapp.net", i)
		_ = d.UpsertContact(ctx, db.Contact{JID: bj, Phone: fmt.Sprintf("91990000%04d", i), FullName: "Corp Flood"})
		_ = d.SetChatBlocked(ctx, bj, true)
	}
	_ = d.UpsertContact(ctx, db.Contact{JID: "555444@lid", LID: "555444@lid", FullName: "Corp LID Hidden"})
	cts, err := d.ResolveContact(ctx, "Corp", 5)
	if err != nil || len(cts) != 1 || cts[0].JID != okJID {
		t.Fatalf("expected ResolveContact to return only Visible Corp without truncation, got %+v err=%v", cts, err)
	}

	// 3. BusinessName persisted chats.is_business = 1 in SQLite across DB reopen.
	_ = d.Close()
	d2, err := db.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d2.Close() }()
	ch, err := d2.GetChat(ctx, okJID)
	if err != nil || ch == nil || !ch.IsBusiness {
		t.Fatalf("expected IsBusiness=true persisted in SQLite across reopen, got %+v err=%v", ch, err)
	}
}

func TestExportWhatsAppNativeTxtAndZip(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(t.TempDir() + "/waconnect.db")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	aliceJID := "919800001111@s.whatsapp.net"
	blkJID := "919800009999@s.whatsapp.net"
	blkLID := "777666555@lid"
	tsBase := time.Date(2026, 12, 9, 15, 4, 0, 0, time.Local).Unix()

	// Insert a raw @lid message BEFORE UpsertLID so messages holds the literal @lid row.
	if err := d.UpsertMessage(ctx, db.Message{
		ChatJID: blkLID, ID: "lid_secret", SenderJID: blkLID, Timestamp: tsBase + 1,
		MsgType: "text", Body: "Secret LID leak must never export",
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertLID(ctx, blkLID, blkJID); err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: aliceJID, Name: "Alice", Phone: "919800001111", LastMessageAt: tsBase + 100},
			{JID: blkJID, Name: "Blocked Boss", Phone: "919800009999", LastMessageAt: tsBase + 100},
		},
		Messages: []db.Message{
			{ChatJID: aliceJID, ID: "m1", SenderJID: aliceJID, Timestamp: tsBase, MsgType: "text", Body: "Line 1\nLine 2"},
			{ChatJID: aliceJID, ID: "m2", SenderJID: "me@s.whatsapp.net", FromMe: true, Timestamp: tsBase + 60, MsgType: "text", Body: "Your OTP is 482910"},
			{ChatJID: aliceJID, ID: "m3", SenderJID: aliceJID, Timestamp: tsBase + 120, MsgType: "image", MediaMime: "image/jpeg", MediaCaption: "Sunset photo", MediaDirectPath: "/v/1", MediaKey: []byte{1, 2}},
			{ChatJID: aliceJID, ID: "m4", SenderJID: aliceJID, Timestamp: tsBase + 180, MsgType: "document", MediaFilename: "../../etc/passwd.pdf", MediaMime: "application/pdf", MediaDirectPath: "/v/2", MediaKey: []byte{3, 4}},
			{ChatJID: aliceJID, ID: "m5", SenderJID: aliceJID, Timestamp: tsBase + 240, MsgType: "image", MediaMime: "image/png", MediaDirectPath: "/v/3", MediaKey: []byte{5, 6}},
			{ChatJID: aliceJID, ID: "m6", SenderJID: aliceJID, Timestamp: tsBase + 300, MsgType: "voice_note", MediaMime: "audio/ogg", MediaDirectPath: "/v/4", MediaKey: []byte{7, 8}},
			{ChatJID: aliceJID, ID: "m7", SenderJID: aliceJID, Timestamp: tsBase + 360, MsgType: "deleted", Body: "[deleted]"},
			{ChatJID: aliceJID, ID: "m8", SenderJID: "me@s.whatsapp.net", FromMe: true, Timestamp: tsBase + 420, MsgType: "deleted", Body: "[deleted]"},
			{ChatJID: blkJID, ID: "b1", SenderJID: blkJID, Timestamp: tsBase + 50, MsgType: "text", Body: "Blocked chat secret"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.SetChatBlocked(ctx, blkJID, true); err != nil {
		t.Fatal(err)
	}

	expDir := t.TempDir()

	// 1. Native WhatsApp .txt export (Without Media).
	waRes, err := d.Export(ctx, db.ExportOptions{
		ChatJIDs:  []string{aliceJID},
		Format:    "whatsapp",
		OutputDir: expDir,
		OwnName:   "Anand",
	})
	if err != nil {
		t.Fatalf("Export(whatsapp) failed: %v", err)
	}
	if waRes.Format != "whatsapp" || waRes.MessageCount != 8 || waRes.ChatCount != 1 {
		t.Fatalf("unexpected whatsapp export result: %+v", waRes)
	}
	base := filepath.Base(waRes.Path)
	if !strings.HasPrefix(base, "WhatsApp_Chat_with_alice_") || !strings.HasSuffix(base, ".txt") {
		t.Fatalf("unexpected whatsapp filename: %q", base)
	}
	if fi, err := os.Stat(waRes.Path); err != nil {
		t.Fatalf("stat whatsapp export: %v", err)
	} else if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on whatsapp export, got %v", fi.Mode().Perm())
	}
	rawTxt, err := os.ReadFile(waRes.Path)
	if err != nil {
		t.Fatal(err)
	}
	txt := string(rawTxt)
	for _, want := range []string{
		"09/12/2026, 15:04 - Alice: Line 1\nLine 2\n",
		"09/12/2026, 15:05 - Anand: Your OTP is [REDACTED_OTP]\n",
		"09/12/2026, 15:06 - Alice: <Media omitted>\nSunset photo\n",
		"09/12/2026, 15:10 - Alice: This message was deleted\n",
		"09/12/2026, 15:11 - Anand: You deleted this message\n",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("whatsapp export missing %q\nfull output:\n%s", want, txt)
		}
	}
	if strings.Contains(txt, "482910") || strings.Contains(txt, "Blocked chat secret") {
		t.Fatalf("whatsapp export leaked OTP or blocked chat:\n%s", txt)
	}

	// 2. Native WhatsApp .zip export (Include Media) — verify zip-slip sanitization, symlink rejection & fallback.
	mediaDir := t.TempDir()
	imgPath := filepath.Join(mediaDir, "sunset.jpg")
	pdfPath := filepath.Join(mediaDir, "doc.pdf")
	targetSecret := filepath.Join(mediaDir, "secret.txt")
	symlinkPath := filepath.Join(mediaDir, "evil.png")
	_ = os.WriteFile(imgPath, []byte("FAKEJPEGDATA"), 0o600)
	_ = os.WriteFile(pdfPath, []byte("%PDF-1.7-test"), 0o600)
	_ = os.WriteFile(targetSecret, []byte("DO_NOT_EXFILTRATE"), 0o600)
	_ = os.Symlink(targetSecret, symlinkPath)

	resolver := func(_ context.Context, m db.Message) (string, error) {
		switch m.ID {
		case "m3":
			return imgPath, nil
		case "m4":
			return pdfPath, nil
		case "m5":
			return symlinkPath, nil // symlink must be rejected!
		default:
			return "", os.ErrNotExist // missing -> <Media omitted>
		}
	}
	zipRes, err := d.Export(ctx, db.ExportOptions{
		ChatJIDs:      []string{aliceJID},
		Format:        "zip",
		OutputDir:     expDir,
		OwnName:       "Anand",
		MediaResolver: resolver,
	})
	if err != nil {
		t.Fatalf("Export(zip) failed: %v", err)
	}
	if zipRes.Format != "zip" || zipRes.MessageCount != 8 || zipRes.MediaCount != 2 || zipRes.MediaOmitted != 2 {
		t.Fatalf("unexpected zip export result: %+v", zipRes)
	}
	if !strings.HasSuffix(zipRes.Path, ".zip") {
		t.Fatalf("expected .zip extension, got %q", zipRes.Path)
	}
	if fi, err := os.Stat(zipRes.Path); err != nil {
		t.Fatalf("stat zip export: %v", err)
	} else if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on zip export, got %v", fi.Mode().Perm())
	}

	zr, err := zip.OpenReader(zipRes.Path)
	if err != nil {
		t.Fatalf("open zip failed: %v", err)
	}
	defer func() { _ = zr.Close() }()

	entries := make(map[string]string, len(zr.File))
	for _, zf := range zr.File {
		if strings.Contains(zf.Name, "..") || strings.Contains(zf.Name, "/") || strings.Contains(zf.Name, "\\") {
			t.Fatalf("zip-slip unsafe entry name: %q", zf.Name)
		}
		rc, err := zf.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(rc)
		_ = rc.Close()
		entries[zf.Name] = string(b)
	}
	chatTxt, ok := entries["_chat.txt"]
	if !ok {
		t.Fatalf("zip missing _chat.txt, entries=%v", entries)
	}
	if entries["00000001-sunset.jpg"] != "FAKEJPEGDATA" {
		t.Fatalf("expected 00000001-sunset.jpg in zip, got entries=%v", entries)
	}
	if entries["00000002-passwd.pdf"] != "%PDF-1.7-test" {
		t.Fatalf("expected sanitized 00000002-passwd.pdf in zip, got entries=%v", entries)
	}
	if len(entries) != 3 { // _chat.txt + 2 safe media files (symlink rejected!)
		t.Fatalf("expected 3 zip entries (symlink excluded), got %d: %v", len(entries), entries)
	}
	for _, want := range []string{
		"<attached: 00000001-sunset.jpg>\nSunset photo\n",
		"<attached: 00000002-passwd.pdf>\n",
		"09/12/2026, 15:08 - Alice: <Media omitted>\n", // m5 symlink rejected -> omitted
		"09/12/2026, 15:09 - Alice: <Media omitted>\n", // m6 missing -> omitted
	} {
		if !strings.Contains(chatTxt, want) {
			t.Fatalf("_chat.txt missing %q\ncontent:\n%s", want, chatTxt)
		}
	}

	// 3. MaxMediaFiles cap stops bundling after 1 file and omits remaining media cleanly.
	capRes, err := d.Export(ctx, db.ExportOptions{
		ChatJIDs:      []string{aliceJID},
		Format:        "zip",
		OutputDir:     expDir,
		MaxMediaFiles: 1,
		MediaResolver: resolver,
	})
	if err != nil || capRes.MediaCount != 1 || capRes.MediaOmitted != 3 {
		t.Fatalf("expected MaxMediaFiles=1 -> MediaCount=1 MediaOmitted=3, got %+v err=%v", capRes, err)
	}

	// 4. All-chats export excludes direct blocked chat AND raw @lid blocked chat at SQL level.
	allRes, err := d.Export(ctx, db.ExportOptions{Format: "whatsapp", OutputDir: expDir})
	if err != nil {
		t.Fatalf("Export(all whatsapp) failed: %v", err)
	}
	allRaw, _ := os.ReadFile(allRes.Path)
	allTxt := string(allRaw)
	if strings.Contains(allTxt, "Blocked chat secret") || strings.Contains(allTxt, "Secret LID leak") {
		t.Fatalf("all-chats export leaked blocked chat or raw LID:\n%s", allTxt)
	}
	if !strings.Contains(allTxt, "[Alice] Alice: Line 1\nLine 2") {
		t.Fatalf("expected multi-chat prefix in all-chats whatsapp export:\n%s", allTxt)
	}

	// 5. Explicit export of blocked chat (or its LID) fails.
	if _, err := d.Export(ctx, db.ExportOptions{ChatJIDs: []string{blkLID}, Format: "whatsapp", OutputDir: expDir}); err == nil {
		t.Fatal("expected blocked LID export to fail")
	}

	// 6. Media-header Business template preserves BOTH caption and body; "[Sticker]" (capital S) is stripped;
	//    trailing-dot document filename infers extension; cancelled context never commits archive.
	tplJID := "919800002222@s.whatsapp.net"
	_ = d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: tplJID, Name: "Acme Biz", Phone: "919800002222", LastMessageAt: tsBase + 500}},
		Messages: []db.Message{
			{ChatJID: tplJID, ID: "t1", SenderJID: tplJID, Timestamp: tsBase + 480, MsgType: "template", MediaMime: "image/jpeg", MediaCaption: "Flash Sale", Body: "50% off today [Buttons: Stop promotions]"},
			{ChatJID: tplJID, ID: "t2", SenderJID: tplJID, Timestamp: tsBase + 540, MsgType: "sticker", Body: "[Sticker]"},
			{ChatJID: tplJID, ID: "t3", SenderJID: tplJID, Timestamp: tsBase + 600, MsgType: "document", MediaFilename: "report.", MediaMime: "application/pdf"},
		},
	})
	tplRes, err := d.Export(ctx, db.ExportOptions{
		ChatJIDs:  []string{tplJID},
		Format:    "zip",
		OutputDir: expDir,
		MediaResolver: func(_ context.Context, m db.Message) (string, error) {
			if m.ID == "t3" {
				return pdfPath, nil
			}
			return "", os.ErrNotExist
		},
	})
	if err != nil {
		t.Fatalf("template/sticker zip export failed: %v", err)
	}
	tzr, err := zip.OpenReader(tplRes.Path)
	if err != nil {
		t.Fatal(err)
	}
	var tplChat string
	var gotReportPDF bool
	for _, zf := range tzr.File {
		if zf.Name == "00000001-report.pdf" {
			gotReportPDF = true
		}
		if zf.Name == "_chat.txt" {
			rc, _ := zf.Open()
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			tplChat = string(b)
		}
	}
	_ = tzr.Close()
	if !gotReportPDF {
		t.Fatalf("expected trailing-dot 'report.' to infer 00000001-report.pdf in zip")
	}
	if !strings.Contains(tplChat, "<Media omitted>\nFlash Sale\n50% off today [Buttons: Stop promotions]\n") {
		t.Fatalf("expected media-header template to preserve BOTH caption and body, got:\n%s", tplChat)
	}
	if strings.Contains(tplChat, "[Sticker]") {
		t.Fatalf("expected capital [Sticker] placeholder stripped, got:\n%s", tplChat)
	}

	// Cancelled parent context during final MediaResolver call must NOT commit a truncated zip.
	cCtx, cancel := context.WithCancel(ctx)
	cancelOut := filepath.Join(expDir, "cancelled.zip")
	if _, err := d.Export(cCtx, db.ExportOptions{
		ChatJIDs:   []string{tplJID},
		Format:     "zip",
		OutputPath: cancelOut,
		MediaResolver: func(_ context.Context, m db.Message) (string, error) {
			if m.ID == "t3" {
				cancel()
			}
			return "", context.Canceled
		},
	}); err == nil {
		t.Fatal("expected cancelled export to return context error")
	}
	if _, err := os.Stat(cancelOut); !os.IsNotExist(err) {
		t.Fatalf("cancelled export must not leave committed file %q", cancelOut)
	}
}

func TestSQLiteFilePermissionsAndResolvePNToLID(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "waconnect.db")
	d, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	if runtime.GOOS != "windows" {
		fi, err := os.Stat(dbPath)
		if err != nil {
			t.Fatalf("stat db: %v", err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 permissions on waconnect.db, got %04o", fi.Mode().Perm())
		}
	}

	if err := d.UpsertLID(ctx, "123456789012345@lid", "919876543210@s.whatsapp.net"); err != nil {
		t.Fatalf("upsert lid: %v", err)
	}
	if got := d.ResolvePNToLID("919876543210@s.whatsapp.net"); got != "123456789012345@lid" {
		t.Fatalf("expected 123456789012345@lid, got %q", got)
	}
	if got := d.ResolvePNToLID("919876543210:12@s.whatsapp.net"); got != "123456789012345@lid" {
		t.Fatalf("expected AD-stripped PN lookup to return @lid, got %q", got)
	}
	if got := d.ResolvePNToLID("910000000000@s.whatsapp.net"); got != "" {
		t.Fatalf("expected empty for unmapped PN, got %q", got)
	}
}

func TestFormatSQLiteFileURIWindowsAndPOSIX(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{
			in:   `/Users/alice/.waconnect/waconnect.db`,
			want: `file:///Users/alice/.waconnect/waconnect.db`,
		},
		{
			in:   `C:\Users\Alice Smith\.waconnect\waconnect.db`,
			want: `file:///C:/Users/Alice%20Smith/.waconnect/waconnect.db`,
		},
		{
			in:   `D:\data\team#1\whatsapp_session.db`,
			want: `file:///D:/data/team%231/whatsapp_session.db`,
		},
		{
			in:   `\\fileserver\share\waconnect.db`,
			want: `file://fileserver/share/waconnect.db`,
		},
	}
	for _, tc := range cases {
		if got := db.FormatSQLiteFileURI(tc.in); got != tc.want {
			t.Errorf("FormatSQLiteFileURI(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
