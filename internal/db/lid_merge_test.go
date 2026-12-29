package db_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestLateLIDMappingMergesSplitChatsAndPreservesFirewall(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "merge.db")
	d, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	now := time.Now().Unix()
	lidJID := "12345000001@lid"
	pnJID := "919800123456@s.whatsapp.net"

	// Phase 1: Messages, contact, reaction, poll, and label arrive under @lid BEFORE phone mapping is known.
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{
			{JID: lidJID, Name: "Rohan", UnreadCount: 2, LastMessageAt: now - 300, LastMessageText: "Hey from LID"},
			{JID: pnJID, Name: "", Phone: "919800123456", UnreadCount: 1, LastMessageAt: now - 60, LastMessageText: "Newer on phone"},
		},
		Contacts: []db.Contact{
			{JID: lidJID, PushName: "Rohan P"},
		},
		Messages: []db.Message{
			{ChatJID: lidJID, ID: "m1", SenderJID: lidJID, SenderName: "Rohan", Timestamp: now - 300, MsgType: "text", Body: "Hey from LID"},
			{ChatJID: pnJID, ID: "m2", SenderJID: pnJID, SenderName: "Rohan", Timestamp: now - 60, MsgType: "text", Body: "Newer on phone"},
		},
		Reactions: []db.Reaction{
			{ChatJID: lidJID, TargetMsgID: "m1", SenderJID: lidJID, Emoji: "🔥", Timestamp: now - 250},
		},
		Polls: []db.Poll{
			{ChatJID: lidJID, MsgID: "p1", Question: "Lunch?", Options: []string{"Pizza", "Tacos"}, CreatorJID: lidJID},
		},
		PollVotes: []db.PollVote{
			{ChatJID: lidJID, PollMsgID: "p1", VoterJID: lidJID, VoterName: "Rohan", Selected: []string{"Pizza"}, UpdatedAt: now - 200},
		},
	}); err != nil {
		t.Fatalf("seed split chats: %v", err)
	}
	if err := d.UpsertLabel(ctx, db.Label{ID: "lbl1", Name: "Friends"}); err != nil {
		t.Fatalf("upsert label: %v", err)
	}
	if err := d.SetLabelAssociation(ctx, "lbl1", lidJID, "", true); err != nil {
		t.Fatalf("label lid chat: %v", err)
	}

	// Confirm both split chats exist before mapping arrives.
	chatsBefore, err := d.ListChats(ctx, db.ListFilter{Limit: 20})
	if err != nil || len(chatsBefore) != 2 {
		t.Fatalf("expected 2 split chats before mapping, got %d err=%v", len(chatsBefore), err)
	}

	// Phase 2: Late LID -> PN mapping arrives.
	if err := d.UpsertLID(ctx, lidJID, pnJID); err != nil {
		t.Fatalf("upsert late lid mapping: %v", err)
	}

	// Verify split chats collapsed cleanly into 1 canonical phone chat.
	chatsAfter, err := d.ListChats(ctx, db.ListFilter{Limit: 20})
	if err != nil || len(chatsAfter) != 1 {
		t.Fatalf("expected 1 merged chat after LID mapping, got %d (%+v) err=%v", len(chatsAfter), chatsAfter, err)
	}
	ch := chatsAfter[0]
	if ch.JID != pnJID || ch.LID != lidJID || ch.Name != "Rohan" || ch.UnreadCount != 3 {
		t.Fatalf("unexpected merged chat metadata: %+v", ch)
	}

	// Both m1 and m2 must now appear in pnJID thread and FTS5 search must find m1 under pnJID.
	msgs, err := d.ReadThread(ctx, pnJID, 20, 0, 0)
	if err != nil || len(msgs) != 2 {
		t.Fatalf("expected 2 merged messages in pnJID thread, got %d err=%v", len(msgs), err)
	}
	if msgs[0].ID != "m1" || msgs[0].SenderJID != pnJID || msgs[1].ID != "m2" {
		t.Fatalf("unexpected merged thread messages: %+v", msgs)
	}
	hits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "Hey from LID", Limit: 10})
	if err != nil || len(hits) != 1 || hits[0].Message.ChatJID != pnJID {
		t.Fatalf("expected FTS5 search to find merged message under pnJID, got %+v err=%v", hits, err)
	}

	// Reactions, polls, and label associations must all follow to pnJID.
	rx := d.ReactionsForMessages(ctx, pnJID, []string{"m1"})
	if len(rx["m1"]) != 1 || rx["m1"][0].Emoji != "🔥" {
		t.Fatalf("expected reaction migrated to pnJID, got %+v", rx)
	}
	tallies := d.PollTallies(ctx, pnJID, []string{"p1"})
	if len(tallies["p1"]) == 0 || tallies["p1"][0].Count != 1 {
		t.Fatalf("expected poll + vote migrated to pnJID, got %+v", tallies)
	}
	labeledChats, err := d.ListChats(ctx, db.ListFilter{Label: "Friends", Limit: 10})
	if err != nil || len(labeledChats) != 1 || labeledChats[0].JID != pnJID {
		t.Fatalf("expected label migrated to pnJID, got %+v err=%v", labeledChats, err)
	}

	// Phase 3: Blocked @lid chat MUST keep firewall block active on canonical phone JID after merge.
	blkLID := "999000111222@lid"
	blkPN := "919800999888@s.whatsapp.net"
	if err := d.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: blkLID, Name: "Secret Contact", LastMessageAt: now}},
		Messages: []db.Message{
			{ChatJID: blkLID, ID: "s1", SenderJID: blkLID, Timestamp: now, MsgType: "text", Body: "top secret"},
		},
	}); err != nil {
		t.Fatalf("seed blocked lid: %v", err)
	}
	if err := d.SetChatBlocked(ctx, blkLID, true); err != nil {
		t.Fatalf("block lid: %v", err)
	}
	if err := d.UpsertLID(ctx, blkLID, blkPN); err != nil {
		t.Fatalf("map blocked lid: %v", err)
	}
	if !d.IsBlocked(blkPN) || !d.IsBlocked(blkLID) {
		t.Fatalf("firewall block must propagate to canonical pnJID on merge (pn=%v lid=%v)", d.IsBlocked(blkPN), d.IsBlocked(blkLID))
	}
	secretHits, err := d.SearchMessages(ctx, db.SearchOptions{Query: "top secret", Limit: 10})
	if err != nil || len(secretHits) != 0 {
		t.Fatalf("merged blocked chat leaked into search: %+v", secretHits)
	}
}
