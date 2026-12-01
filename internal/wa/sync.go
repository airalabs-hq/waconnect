package wa

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/airalabs-hq/waconnect/internal/store"
)

func (m *Manager) handleEvent(rawEvt any) {
	ctx := context.Background()

	switch evt := rawEvt.(type) {
	case *events.Connected:
		m.mu.Lock()
		m.state = "connected"
		m.qrCode = ""
		m.qrPNG = nil
		m.qrASCII = ""
		m.pairingCode = ""
		m.lastError = ""
		m.updatedAt = time.Now().Unix()
		client := m.client
		m.mu.Unlock()

		// Populate joined group names and stored contacts asynchronously.
		go m.syncMetadata(client)

	case *events.Disconnected:
		m.mu.Lock()
		if m.state == "connected" {
			m.state = "disconnected"
		}
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.LoggedOut:
		m.logger.Printf("WhatsApp session logged out (%s); resetting local session cleanly", evt.Reason)
		go func() {
			_ = m.ResetSession(context.Background(), false)
			m.mu.Lock()
			m.state = "logged_out"
			m.lastError = fmt.Sprintf("WhatsApp unlinked (%s) — scan QR again to reconnect", evt.Reason)
			m.updatedAt = time.Now().Unix()
			m.mu.Unlock()
		}()

	case *events.Message:
		m.ingestMessage(ctx, evt)

	case *events.HistorySync:
		m.ingestHistorySync(ctx, evt)

	case *events.PushName:
		if !evt.JID.IsEmpty() && evt.NewPushName != "" {
			jidStr := normalizeJID(ctx, m.client, m.appStore, evt.JID)
			phone := ""
			if strings.HasSuffix(jidStr, "@s.whatsapp.net") {
				phone = strings.Split(jidStr, "@")[0]
			}
			_ = m.appStore.UpsertContact(ctx, store.Contact{
				JID:      jidStr,
				Phone:    phone,
				PushName: evt.NewPushName,
			})
		}

	case *events.Contact:
		if !evt.JID.IsEmpty() && evt.Action != nil {
			jidStr := normalizeJID(ctx, m.client, m.appStore, evt.JID)
			phone := ""
			if strings.HasSuffix(jidStr, "@s.whatsapp.net") {
				phone = strings.Split(jidStr, "@")[0]
			}
			_ = m.appStore.UpsertContact(ctx, store.Contact{
				JID:      jidStr,
				Phone:    phone,
				FullName: evt.Action.GetFullName(),
			})
		}
	}
}

func (m *Manager) syncMetadata(client interface {
	GetJoinedGroups(context.Context) ([]*types.GroupInfo, error)
}) {
	if client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	groups, err := client.GetJoinedGroups(ctx)
	if err != nil {
		return
	}
	for _, g := range groups {
		if g == nil || g.JID.IsEmpty() {
			continue
		}
		_ = m.appStore.UpsertChat(ctx, store.Chat{
			JID:         g.JID.ToNonAD().String(),
			Name:        g.Name,
			IsGroup:     true,
			UnreadCount: -1,
		})
	}
}

func (m *Manager) ingestHistorySync(ctx context.Context, evt *events.HistorySync) {
	if evt == nil || evt.Data == nil {
		return
	}

	// 1. Ingest explicit phone <-> LID mappings first so all subsequent chats/messages resolve cleanly.
	for _, mapping := range evt.Data.GetPhoneNumberToLidMappings() {
		pn := strings.TrimSpace(mapping.GetPnJID())
		lid := strings.TrimSpace(mapping.GetLidJID())
		if pn != "" && lid != "" {
			_ = m.appStore.UpsertLIDMapping(ctx, lid, pn)
		}
	}

	// 2. Ingest push names.
	for _, pn := range evt.Data.GetPushnames() {
		id := strings.TrimSpace(pn.GetID())
		name := strings.TrimSpace(pn.GetPushname())
		if id == "" || name == "" {
			continue
		}
		resolved := m.appStore.ResolveLID(ctx, id)
		phone := ""
		if strings.HasSuffix(resolved, "@s.whatsapp.net") {
			phone = strings.Split(resolved, "@")[0]
		}
		_ = m.appStore.UpsertContact(ctx, store.Contact{
			JID:      resolved,
			Phone:    phone,
			PushName: name,
		})
	}

	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()

	// 3. Ingest conversations and their historical messages.
	for _, conv := range evt.Data.GetConversations() {
		rawID := strings.TrimSpace(conv.GetID())
		if rawID == "" || strings.HasSuffix(rawID, "@broadcast") || strings.HasSuffix(rawID, "@newsletter") {
			continue
		}
		if lid, pn := conv.GetLidJID(), conv.GetPnJID(); lid != "" && pn != "" {
			_ = m.appStore.UpsertLIDMapping(ctx, lid, pn)
		}

		chatJID, err := types.ParseJID(rawID)
		if err != nil {
			continue
		}
		resolvedChat := normalizeJID(ctx, client, m.appStore, chatJID)
		if resolvedChat == "" {
			continue
		}
		name := firstNonEmpty(conv.GetDisplayName(), conv.GetName())
		phone := ""
		if strings.HasSuffix(resolvedChat, "@s.whatsapp.net") {
			phone = strings.Split(resolvedChat, "@")[0]
		}
		_ = m.appStore.UpsertChat(ctx, store.Chat{
			JID:           resolvedChat,
			Name:          name,
			Phone:         phone,
			LID:           conv.GetLidJID(),
			IsGroup:       chatJID.Server == types.GroupServer,
			UnreadCount:   int(conv.GetUnreadCount()),
			Archived:      conv.GetArchived(),
			LastMessageAt: int64(conv.GetLastMsgTimestamp()),
		})

		if client == nil {
			continue
		}
		for _, hMsg := range conv.GetMessages() {
			webMsg := hMsg.GetMessage()
			if webMsg == nil {
				continue
			}
			parsed, err := client.ParseWebMessage(chatJID, webMsg)
			if err != nil || parsed == nil {
				continue
			}
			m.ingestMessage(ctx, parsed)
		}
	}
}

func (m *Manager) ingestMessage(ctx context.Context, evt *events.Message) {
	if evt == nil || evt.Message == nil {
		return
	}
	if evt.Info.Chat.Server == types.BroadcastServer || evt.Info.Chat.Server == types.NewsletterServer {
		return
	}

	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()

	chatJID := normalizeJID(ctx, client, m.appStore, evt.Info.Chat)
	senderJID := normalizeJID(ctx, client, m.appStore, evt.Info.Sender)
	if chatJID == "" {
		return
	}

	// Capture push name as a contact signal.
	if evt.Info.PushName != "" && !evt.Info.IsFromMe && senderJID != "" {
		phone := ""
		if strings.HasSuffix(senderJID, "@s.whatsapp.net") {
			phone = strings.Split(senderJID, "@")[0]
		}
		_ = m.appStore.UpsertContact(ctx, store.Contact{
			JID:      senderJID,
			Phone:    phone,
			PushName: evt.Info.PushName,
		})
	}

	extracted := extractContent(evt.Message)
	if extracted.skip {
		return
	}

	senderName := evt.Info.PushName
	if evt.Info.IsFromMe {
		senderName = "Me"
	} else if senderName == "" {
		senderName = senderJID
	}

	ts := evt.Info.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}

	_ = m.appStore.UpsertMessage(ctx, store.Message{
		ChatJID:       chatJID,
		ID:            evt.Info.ID,
		SenderJID:     senderJID,
		SenderName:    senderName,
		FromMe:        evt.Info.IsFromMe,
		Timestamp:     ts,
		MsgType:       extracted.msgType,
		Body:          extracted.body,
		MediaCaption:  extracted.caption,
		MediaMime:     extracted.mime,
		MediaFilename: extracted.filename,
		ReplyToID:     extracted.replyToID,
	})
}

type extractedMsg struct {
	msgType   string
	body      string
	caption   string
	mime      string
	filename  string
	replyToID string
	skip      bool
}

func extractContent(msg *waE2E.Message) extractedMsg {
	if msg == nil {
		return extractedMsg{skip: true}
	}
	// Unwrap common containers.
	if inner := msg.GetEphemeralMessage().GetMessage(); inner != nil {
		msg = inner
	}
	if inner := msg.GetViewOnceMessage().GetMessage(); inner != nil {
		msg = inner
	}
	if inner := msg.GetViewOnceMessageV2().GetMessage(); inner != nil {
		msg = inner
	}
	if inner := msg.GetDocumentWithCaptionMessage().GetMessage(); inner != nil {
		msg = inner
	}
	if edited := msg.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage(); edited != nil {
		msg = edited
	}

	switch {
	case msg.GetConversation() != "":
		return extractedMsg{msgType: "text", body: msg.GetConversation()}

	case msg.GetExtendedTextMessage() != nil:
		etm := msg.GetExtendedTextMessage()
		return extractedMsg{
			msgType:   "text",
			body:      etm.GetText(),
			replyToID: etm.GetContextInfo().GetStanzaID(),
		}

	case msg.GetImageMessage() != nil:
		im := msg.GetImageMessage()
		return extractedMsg{
			msgType:   "image",
			caption:   im.GetCaption(),
			mime:      im.GetMimetype(),
			replyToID: im.GetContextInfo().GetStanzaID(),
		}

	case msg.GetVideoMessage() != nil:
		vm := msg.GetVideoMessage()
		return extractedMsg{
			msgType:   "video",
			caption:   vm.GetCaption(),
			mime:      vm.GetMimetype(),
			replyToID: vm.GetContextInfo().GetStanzaID(),
		}

	case msg.GetAudioMessage() != nil:
		am := msg.GetAudioMessage()
		msgType := "audio"
		if am.GetPTT() {
			msgType = "voice_note"
		}
		dur := am.GetSeconds()
		body := fmt.Sprintf("[%s, %ds]", msgType, dur)
		return extractedMsg{
			msgType:   msgType,
			body:      body,
			mime:      am.GetMimetype(),
			replyToID: am.GetContextInfo().GetStanzaID(),
		}

	case msg.GetDocumentMessage() != nil:
		dm := msg.GetDocumentMessage()
		return extractedMsg{
			msgType:   "document",
			caption:   dm.GetCaption(),
			mime:      dm.GetMimetype(),
			filename:  firstNonEmpty(dm.GetFileName(), dm.GetTitle()),
			replyToID: dm.GetContextInfo().GetStanzaID(),
		}

	case msg.GetLocationMessage() != nil:
		lm := msg.GetLocationMessage()
		return extractedMsg{
			msgType: "location",
			body:    fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(lm.GetName(), lm.GetAddress(), "pin"), lm.GetDegreesLatitude(), lm.GetDegreesLongitude()),
		}

	case msg.GetContactMessage() != nil:
		cm := msg.GetContactMessage()
		return extractedMsg{
			msgType: "contact",
			body:    fmt.Sprintf("[Contact: %s]", cm.GetDisplayName()),
		}

	case msg.GetPollCreationMessage() != nil:
		pm := msg.GetPollCreationMessage()
		return extractedMsg{
			msgType: "poll",
			body:    fmt.Sprintf("[Poll: %s]", pm.GetName()),
		}

	case msg.GetStickerMessage() != nil:
		return extractedMsg{msgType: "sticker", body: "[Sticker]"}

	default:
		return extractedMsg{skip: true}
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
