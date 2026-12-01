package wa

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestResolveReactionSender(t *testing.T) {
	own := types.NewJID("919999999999", types.DefaultUserServer)
	peer := types.NewJID("919876543210", types.DefaultUserServer)
	other := types.NewJID("919111222333", types.DefaultUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)

	t.Run("incoming group message uses original sender", func(t *testing.T) {
		got := resolveReactionSender(group, own, &db.Message{
			ChatJID: group.String(), ID: "m1", SenderJID: other.String(), FromMe: false,
		})
		if got.String() != other.String() {
			t.Fatalf("got %s, want %s", got, other)
		}
	})

	t.Run("incoming DM uses peer JID", func(t *testing.T) {
		got := resolveReactionSender(peer, own, &db.Message{
			ChatJID: peer.String(), ID: "m2", SenderJID: peer.String(), FromMe: false,
		})
		if got.String() != peer.String() {
			t.Fatalf("got %s, want %s", got, peer)
		}
	})

	t.Run("own message in group uses own JID", func(t *testing.T) {
		got := resolveReactionSender(group, own, &db.Message{
			ChatJID: group.String(), ID: "m3", SenderJID: own.String(), FromMe: true,
		})
		if got.String() != own.String() {
			t.Fatalf("got %s, want %s", got, own)
		}
	})

	t.Run("missing DM message falls back to DM peer", func(t *testing.T) {
		got := resolveReactionSender(peer, own, nil)
		if got.String() != peer.String() {
			t.Fatalf("got %s, want %s", got, peer)
		}
	})
}

func TestBuildReplyContextInfo(t *testing.T) {
	own := types.NewJID("919999999999", types.DefaultUserServer)
	other := types.NewJID("919111222333", types.DefaultUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)

	ci := buildReplyContextInfo(group, own, "msg_42", &db.Message{
		ChatJID: group.String(), ID: "msg_42", SenderJID: other.String(), FromMe: false, Body: "Ship at 9pm?",
	})
	if ci.GetStanzaID() != "msg_42" {
		t.Fatalf("unexpected StanzaID: %q", ci.GetStanzaID())
	}
	if ci.GetParticipant() != other.String() {
		t.Fatalf("unexpected Participant: %q, want %q", ci.GetParticipant(), other.String())
	}
	if ci.GetQuotedMessage().GetConversation() != "Ship at 9pm?" {
		t.Fatalf("unexpected QuotedMessage: %q", ci.GetQuotedMessage().GetConversation())
	}
}

func TestExtractMediaMetaAndCachedDownload(t *testing.T) {
	docMsg := &waE2E.Message{
		DocumentMessage: &waE2E.DocumentMessage{
			DirectPath:    proto.String("/v/t62.7119-24/12345"),
			MediaKey:      []byte{1, 2, 3, 4},
			FileSHA256:    []byte{5, 6, 7, 8},
			FileEncSHA256: []byte{9, 10, 11, 12},
			FileLength:    proto.Uint64(4096),
			Mimetype:      proto.String("application/pdf"),
			FileName:      proto.String("CNV Ledger Apr-Nov.pdf"),
			Caption:       proto.String("Monthly tally"),
		},
	}
	msgType, _, caption, mimeType, filename, _, meta, skip := extractContent(docMsg)
	if skip || msgType != "document" || caption != "Monthly tally" || mimeType != "application/pdf" || filename != "CNV Ledger Apr-Nov.pdf" {
		t.Fatalf("unexpected extractContent: type=%q cap=%q mime=%q file=%q skip=%v", msgType, caption, mimeType, filename, skip)
	}
	if meta.directPath != "/v/t62.7119-24/12345" || len(meta.mediaKey) != 4 || meta.fileLength != 4096 {
		t.Fatalf("unexpected mediaMeta: %+v", meta)
	}

	destDir := t.TempDir()
	p := mediaFilePath(destDir, "120363@g.us", "MSG1", filename, mimeType, msgType)
	if !strings.HasSuffix(p, filepath.Join("120363_g.us", "MSG1_CNV_Ledger_Apr-Nov.pdf")) {
		t.Fatalf("unexpected mediaFilePath: %s", p)
	}

	// Pre-populate cached file and verify DownloadMedia serves from cache even when disconnected.
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("cached-pdf-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(filepath.Join(destDir, "session.db"), nil, nil)
	gotPath, gotBytes, err := mgr.DownloadMedia(context.Background(), db.Message{
		ChatJID: "120363@g.us", ID: "MSG1", MsgType: "document", MediaMime: mimeType, MediaFilename: filename,
	}, destDir)
	if err != nil || gotPath != p || string(gotBytes) != "cached-pdf-bytes" {
		t.Fatalf("expected cached download hit, got path=%q bytes=%q err=%v", gotPath, string(gotBytes), err)
	}
}

func TestExtractNestedWrapperPollV3AndProtocolEvents(t *testing.T) {
	// Nested Ephemeral -> DocumentWithCaption -> DocumentMessage
	nested := &waE2E.Message{
		EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				DocumentWithCaptionMessage: &waE2E.FutureProofMessage{
					Message: &waE2E.Message{
						DocumentMessage: &waE2E.DocumentMessage{
							FileName: proto.String("design_v2.pdf"),
							Caption:  proto.String("Updated spec"),
							Mimetype: proto.String("application/pdf"),
						},
					},
				},
			},
		},
	}
	mt, _, capTxt, _, fname, _, _, skip := extractContent(nested)
	if skip || mt != "document" || fname != "design_v2.pdf" || capTxt != "Updated spec" {
		t.Fatalf("nested unwrap failed: type=%q file=%q cap=%q skip=%v", mt, fname, capTxt, skip)
	}

	// Modern PollCreationMessageV3
	pollV3 := &waE2E.Message{
		PollCreationMessageV3: &waE2E.PollCreationMessage{
			Name: proto.String("Launch time?"),
			Options: []*waE2E.PollCreationMessage_Option{
				{OptionName: proto.String("8pm")},
				{OptionName: proto.String("9pm")},
			},
		},
	}
	pmt, pbody, _, _, _, _, _, pskip := extractContent(pollV3)
	if pskip || pmt != "poll" || !strings.Contains(pbody, "Launch time?") || !strings.Contains(pbody, "8pm / 9pm") {
		t.Fatalf("PollV3 extract failed: type=%q body=%q skip=%v", pmt, pbody, pskip)
	}

	// Protocol MESSAGE_EDIT and REVOKE update SQLite in place.
	database, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	peer := types.NewJID("919876543210", types.DefaultUserServer)
	_ = database.UpsertMessage(ctx, db.Message{
		ChatJID: peer.String(), ID: "orig_1", SenderJID: peer.String(), SenderName: "Rahul",
		Timestamp: 1700000000, MsgType: "text", Body: "Initial typo",
	})
	mgr := NewManager(filepath.Join(t.TempDir(), "session.db"), database, nil)

	editEvt := &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: peer}},
		Message: &waE2E.Message{
			EditedMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					ProtocolMessage: &waE2E.ProtocolMessage{
						Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
						Key:  &waCommon.MessageKey{ID: proto.String("orig_1")},
						EditedMessage: &waE2E.Message{
							Conversation: proto.String("Fixed text"),
						},
					},
				},
			},
		},
	}
	if !mgr.applyProtocolEvent(ctx, editEvt, nil) {
		t.Fatal("expected edit protocol event to be handled")
	}
	got, _ := database.GetMessage(ctx, peer.String(), "orig_1")
	if got == nil || got.Body != "Fixed text" {
		t.Fatalf("expected updated body 'Fixed text', got %+v", got)
	}

	revokeEvt := &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: peer}},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_REVOKE.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("orig_1")},
			},
		},
	}
	if !mgr.applyProtocolEvent(ctx, revokeEvt, nil) {
		t.Fatal("expected revoke protocol event to be handled")
	}
	got2, _ := database.GetMessage(ctx, peer.String(), "orig_1")
	if got2 == nil || got2.MsgType != "deleted" || got2.Body != "[deleted]" {
		t.Fatalf("expected deleted message after revoke, got %+v", got2)
	}
}
