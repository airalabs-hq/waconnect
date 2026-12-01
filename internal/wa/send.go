package wa

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/store"
)

// SendText sends a text message over WhatsApp and immediately persists the echo to SQLite
// so subsequent thread reads and unreplied checks reflect the reply instantly.
func (m *Manager) SendText(ctx context.Context, chatJID, text, replyToID string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", fmt.Errorf("message text cannot be empty")
	}

	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()

	if client == nil || client.Store == nil || client.Store.ID == nil {
		return "", fmt.Errorf("whatsapp is not paired — scan QR at /pair first")
	}
	if !client.IsConnected() {
		return "", fmt.Errorf("whatsapp daemon is currently disconnected")
	}

	resolved := m.appStore.ResolveLID(ctx, strings.TrimSpace(chatJID))
	targetJID, err := parseTargetJID(resolved)
	if err != nil {
		return "", err
	}

	var waMsg *waE2E.Message
	if strings.TrimSpace(replyToID) != "" {
		waMsg = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String(text),
				ContextInfo: &waE2E.ContextInfo{
					StanzaID: proto.String(strings.TrimSpace(replyToID)),
				},
			},
		}
	} else {
		waMsg = &waE2E.Message{
			Conversation: proto.String(text),
		}
	}

	resp, err := client.SendMessage(ctx, targetJID, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp send failed: %w", err)
	}

	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}

	// Write back to local SQLite immediately so `wa_read_thread` / `wa_unreplied` stay consistent.
	_ = m.appStore.UpsertMessage(ctx, store.Message{
		ChatJID:    targetJID.ToNonAD().String(),
		ID:         resp.ID,
		SenderJID:  client.Store.ID.ToNonAD().String(),
		SenderName: "Me",
		FromMe:     true,
		Timestamp:  ts,
		MsgType:    "text",
		Body:       text,
		ReplyToID:  strings.TrimSpace(replyToID),
	})

	return resp.ID, nil
}

func parseTargetJID(raw string) (types.JID, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return types.EmptyJID, fmt.Errorf("chat_jid is required")
	}
	if strings.Contains(raw, "@") {
		jid, err := types.ParseJID(raw)
		if err != nil {
			return types.EmptyJID, fmt.Errorf("invalid JID %q: %w", raw, err)
		}
		return jid.ToNonAD(), nil
	}
	digits := cleanDigits(raw)
	if len(digits) < 7 {
		return types.EmptyJID, fmt.Errorf("invalid recipient %q: pass a chat JID or international phone number", raw)
	}
	return types.NewJID(digits, types.DefaultUserServer), nil
}
