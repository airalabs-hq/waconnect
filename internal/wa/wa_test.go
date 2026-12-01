package wa

import (
	"testing"

	"go.mau.fi/whatsmeow/types"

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
