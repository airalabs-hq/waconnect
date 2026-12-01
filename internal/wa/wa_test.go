package wa

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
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
