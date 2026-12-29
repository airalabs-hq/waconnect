package wa

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

// SendEvent creates and sends a native WhatsApp Event (calendar invite) with a 32-byte
// MessageSecret so participants' RSVPs can be encrypted and decrypted.
func (m *Manager) SendEvent(ctx context.Context, chatJID, name, description, startSpec, endSpec, joinLink string) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	target, err := parseTargetJID(m.resolveLID(chatJID))
	if err != nil {
		return "", err
	}
	if err := m.checkSendAllowed(chatJID, target.ToNonAD().String()); err != nil {
		return "", err
	}
	m.ensureRecipientLID(ctx, cli, target)
	name = strings.TrimSpace(name)
	if name == "" {
		return "", fmt.Errorf("event_name is required")
	}
	now := time.Now()
	startTS, err := db.ParseFutureTime(startSpec, now)
	if err != nil {
		if ts, pErr := db.ParseTimeSpec(startSpec, now); pErr == nil && ts > 0 {
			startTS = ts
		} else {
			return "", fmt.Errorf("invalid event_start %q: %w", startSpec, err)
		}
	}
	var endPtr *int64
	if es := strings.TrimSpace(endSpec); es != "" {
		if endTS, pErr := db.ParseFutureTime(es, now); pErr == nil && endTS > startTS {
			endPtr = proto.Int64(endTS)
		} else if endTS, pErr2 := db.ParseTimeSpec(es, now); pErr2 == nil && endTS > startTS {
			endPtr = proto.Int64(endTS)
		} else {
			return "", fmt.Errorf("invalid event_end %q (must be after event_start)", endSpec)
		}
	}

	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return "", fmt.Errorf("generate event secret: %w", err)
	}
	ev := &waE2E.EventMessage{
		Name:        proto.String(name),
		StartTime:   proto.Int64(startTS),
		EndTime:     endPtr,
		ContextInfo: m.attachChatEphemeral(target.ToNonAD().String(), nil),
	}
	if desc := strings.TrimSpace(description); desc != "" {
		ev.Description = proto.String(desc)
	}
	if link := strings.TrimSpace(joinLink); link != "" {
		ev.JoinLink = proto.String(link)
	}
	waMsg := &waE2E.Message{
		MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: secret},
		EventMessage:       ev,
	}
	resp, err := cli.SendMessage(ctx, target, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp event send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	body := fmt.Sprintf("[Event: %s | %s]", name, time.Unix(startTS, 0).UTC().Format("2006-01-02 15:04 UTC"))
	if desc := strings.TrimSpace(description); desc != "" {
		body = fmt.Sprintf("[Event: %s | %s | %s]", name, time.Unix(startTS, 0).UTC().Format("2006-01-02 15:04 UTC"), desc)
	}
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "event", Body: body,
	})
	return resp.ID, nil
}

// ParseEventRSVP normalizes user RSVP input ("going", "not_going", "maybe").
func ParseEventRSVP(raw string) (waE2E.EventResponseMessage_EventResponseType, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "going", "yes", "accept":
		return waE2E.EventResponseMessage_GOING, "going", nil
	case "not_going", "notgoing", "no", "decline":
		return waE2E.EventResponseMessage_NOT_GOING, "not_going", nil
	case "maybe", "tentative":
		return waE2E.EventResponseMessage_MAYBE, "maybe", nil
	default:
		return waE2E.EventResponseMessage_UNKNOWN, "", fmt.Errorf("invalid event_rsvp %q (expected going, not_going, or maybe)", raw)
	}
}

// RespondEvent sends an encrypted WhatsApp Event RSVP (going / not_going / maybe).
func (m *Manager) RespondEvent(ctx context.Context, chatJID, eventMsgID, response string) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	target, err := parseTargetJID(m.resolveLID(chatJID))
	if err != nil {
		return "", err
	}
	if err := m.checkSendAllowed(chatJID, target.ToNonAD().String()); err != nil {
		return "", err
	}
	eventMsgID = strings.TrimSpace(eventMsgID)
	if eventMsgID == "" {
		return "", fmt.Errorf("reply_to_id (event message id) is required for event_rsvp")
	}
	rsvpType, rsvpLabel, err := ParseEventRSVP(response)
	if err != nil {
		return "", err
	}
	canonical := target.ToNonAD().String()

	var orig *db.Message
	if m.db != nil {
		orig, _ = m.db.GetMessage(ctx, canonical, eventMsgID)
	}
	ownPN := cli.Store.ID.ToNonAD()
	ownLID := cli.Store.LID.ToNonAD()
	rawCreator := resolveReactionSender(target, ownPN, orig)
	creator := m.resolveGroupParticipantForTarget(ctx, cli, target, rawCreator)

	var secret []byte
	if cli.Store != nil && cli.Store.MsgSecrets != nil {
		candidates := []types.JID{creator}
		if rawCreator != creator {
			candidates = append(candidates, rawCreator)
		}
		if !ownLID.IsEmpty() && (rawCreator == ownPN || creator == ownPN) && creator != ownLID {
			candidates = append(candidates, ownLID)
		}
		for _, cand := range candidates {
			if s, actualSender, sErr := cli.Store.MsgSecrets.GetMessageSecret(ctx, target, cand, eventMsgID); sErr == nil && len(s) == 32 {
				secret = s
				if !actualSender.IsEmpty() {
					creator = actualSender.ToNonAD()
				} else {
					creator = cand
				}
				break
			}
		}
	}
	creator = m.resolveGroupParticipantForTarget(ctx, cli, target, creator)
	if len(secret) != 32 {
		return "", fmt.Errorf("event secret not found for %q (only events synced while connected can be RSVP'd)", eventMsgID)
	}

	ownSender := ownPN
	if creator.Server == types.HiddenUserServer && !ownLID.IsEmpty() {
		ownSender = ownLID
	}
	rsvpPayload, err := proto.Marshal(&waE2E.EventResponseMessage{
		Response:    rsvpType.Enum(),
		TimestampMS: proto.Int64(time.Now().UnixMilli()),
	})
	if err != nil {
		return "", err
	}
	encPayload, encIV, err := encryptEventResponseSecret(ownSender, eventMsgID, creator, secret, rsvpPayload)
	if err != nil {
		return "", fmt.Errorf("encrypt event RSVP: %w", err)
	}

	evKey := cli.BuildMessageKey(target, creator, eventMsgID)
	msg := &waE2E.Message{
		EncEventResponseMessage: &waE2E.EncEventResponseMessage{
			EventCreationMessageKey: evKey,
			EncPayload:              encPayload,
			EncIV:                   encIV,
		},
	}
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp event RSVP failed: %w", err)
	}
	if m.db != nil {
		ts := resp.Timestamp.Unix()
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		_ = m.db.UpsertEventResponse(ctx, db.EventResponse{
			ChatJID: canonical, EventMsgID: eventMsgID,
			SenderJID: ownPN.String(), SenderName: "Me",
			Response: rsvpLabel, Timestamp: ts,
		})
	}
	return resp.ID, nil
}

func encryptEventResponseSecret(modSender types.JID, origMsgID string, origSender types.JID, origSecret, plaintext []byte) ([]byte, []byte, error) {
	useCase := make([]byte, 0, len(origMsgID)+len(origSender.String())+len(modSender.String())+len(whatsmeow.EncSecretEventResponse))
	useCase = append(useCase, origMsgID...)
	useCase = append(useCase, origSender.ToNonAD().String()...)
	useCase = append(useCase, modSender.ToNonAD().String()...)
	useCase = append(useCase, whatsmeow.EncSecretEventResponse...)

	key, err := hkdf.Key(sha256.New, origSecret, nil, string(useCase), 32)
	if err != nil {
		return nil, nil, err
	}
	iv := make([]byte, 12)
	if _, err := rand.Read(iv); err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}
	aad := fmt.Appendf(nil, "%s\x00%s", origMsgID, modSender.ToNonAD().String())
	return gcm.Seal(nil, iv, plaintext, aad), iv, nil
}

// DownloadStatusMedia decrypts and saves a synced WhatsApp Status photo or video to disk.
func (m *Manager) DownloadStatusMedia(ctx context.Context, st db.StatusUpdate, destDir string) (string, []byte, error) {
	msg := db.Message{
		ChatJID:         "status@broadcast",
		ID:              st.ID,
		SenderJID:       st.SenderJID,
		SenderName:      st.SenderName,
		FromMe:          st.FromMe,
		Timestamp:       st.Timestamp,
		MsgType:         st.MsgType,
		Body:            st.Body,
		MediaCaption:    st.MediaCaption,
		MediaMime:       st.MediaMime,
		MediaDirectPath: st.MediaDirectPath,
		MediaKey:        st.MediaKey,
		MediaEncSHA256:  st.MediaEncSHA256,
		MediaSHA256:     st.MediaSHA256,
		MediaFileLength: st.MediaFileLength,
	}
	return m.DownloadMedia(ctx, msg, destDir)
}

// DeleteStatus revokes one of your own posted WhatsApp Status updates.
func (m *Manager) DeleteStatus(ctx context.Context, statusID string) (string, error) {
	if err := m.checkSendAllowed("status@broadcast"); err != nil {
		return "", err
	}
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	statusID = strings.TrimSpace(statusID)
	if statusID == "" {
		return "", fmt.Errorf("message_id (status id) is required for status_delete")
	}
	resp, err := cli.RevokeMessage(ctx, types.StatusBroadcastJID, statusID)
	if err != nil {
		return "", fmt.Errorf("status_delete failed: %w", err)
	}
	if m.db != nil {
		_ = m.db.DeleteStatusLocal(ctx, statusID)
	}
	return resp.ID, nil
}

// GetStatusPrivacy returns who can view your WhatsApp Status updates.
func (m *Manager) GetStatusPrivacy(ctx context.Context) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	list, err := cli.GetStatusPrivacy(ctx)
	if err != nil {
		return "", fmt.Errorf("status_privacy failed: %w", err)
	}
	if len(list) == 0 {
		return "WhatsApp Status privacy: default contacts (no custom lists).", nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "WhatsApp Status privacy (%d setting(s)):", len(list))
	for _, sp := range list {
		def := ""
		if sp.IsDefault {
			def = " [active]"
		}
		visible := make([]string, 0, len(sp.List))
		for _, j := range sp.List {
			jidStr := m.normalizeJID(ctx, j, nil)
			if m.db != nil && (m.db.IsBlocked(jidStr) || m.db.IsBlocked(j.ToNonAD().String())) {
				continue
			}
			visible = append(visible, jidStr)
		}
		fmt.Fprintf(&b, "\n- %s%s (%d JID(s))", sp.Type, def, len(visible))
		for i, jidStr := range visible {
			if i >= 10 {
				fmt.Fprintf(&b, ", +%d more", len(visible)-10)
				break
			}
			if i == 0 {
				b.WriteString(": ")
			} else {
				b.WriteString(", ")
			}
			b.WriteString(jidStr)
		}
	}
	return b.String(), nil
}

// buildDeleteForMePatch builds a WhatsApp appstate patch that deletes a single message for you only.
func buildDeleteForMePatch(target, sender types.JID, msgID string, fromMe bool, msgTimestamp int64, deleteMedia bool) appstate.PatchInfo {
	fromMeBit := "0"
	if fromMe {
		fromMeBit = "1"
	}
	senderPart := "0"
	if !fromMe && target.Server == types.GroupServer && !sender.IsEmpty() {
		senderPart = sender.ToNonAD().String()
	}
	if msgTimestamp <= 0 {
		msgTimestamp = time.Now().Unix()
	}
	return appstate.PatchInfo{
		Type: appstate.WAPatchRegularHigh,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexDeleteMessageForMe, target.ToNonAD().String(), msgID, fromMeBit, senderPart},
			Version: 3,
			Value: &waSyncAction.SyncActionValue{
				DeleteMessageForMeAction: &waSyncAction.DeleteMessageForMeAction{
					DeleteMedia:      proto.Bool(deleteMedia),
					MessageTimestamp: proto.Int64(msgTimestamp),
				},
			},
		}},
	}
}

// parseDisappearingTimer parses "off"/"0"/"24h"/"7d"/"90d" into a WhatsApp disappearing timer duration.
func parseDisappearingTimer(raw string) (time.Duration, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "off", "0":
		return 0, nil
	case "24h", "1d":
		return 24 * time.Hour, nil
	case "7d", "1w":
		return 7 * 24 * time.Hour, nil
	case "90d":
		return 90 * 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("disappearing duration must be 'off', '24h', '7d', or '90d'")
	}
}

// parseLabelColor parses an optional color index (0..19) from text.
func parseLabelColor(raw string) int32 {
	if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && n >= 0 && n <= 20 {
		return int32(n)
	}
	return 0
}
