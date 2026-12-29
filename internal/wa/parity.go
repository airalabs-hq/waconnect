package wa

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

const mediaRetryCooldown = 10 * time.Minute

type mediaRetryResult struct {
	directPath string
	err        error
}

type mediaRetryWaiter struct {
	mediaKey []byte
	ch       chan mediaRetryResult
}

func mediaRetryKey(chatJID, msgID string) string {
	return chatJID + "\x00" + msgID
}

// parsePinDuration normalizes in-chat pin durations ("24h", "7d", "30d") to seconds.
func parsePinDuration(raw string) (uint32, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "7d", "1w":
		return 7 * 24 * 3600, "7d", nil
	case "24h", "1d":
		return 24 * 3600, "24h", nil
	case "30d", "1m":
		return 30 * 24 * 3600, "30d", nil
	default:
		return 0, "", fmt.Errorf("pin_message duration must be '24h', '7d', or '30d' (got %q)", raw)
	}
}

func extractPinInChatMessage(msg *waE2E.Message) *waE2E.PinInChatMessage {
	if msg == nil {
		return nil
	}
	if p := msg.GetPinInChatMessage(); p != nil {
		return p
	}
	if u := unwrapMessage(msg); u != nil {
		return u.GetPinInChatMessage()
	}
	return nil
}

func extractKeepInChatMessage(msg *waE2E.Message) *waE2E.KeepInChatMessage {
	if msg == nil {
		return nil
	}
	if k := msg.GetKeepInChatMessage(); k != nil {
		return k
	}
	if u := unwrapMessage(msg); u != nil {
		return u.GetKeepInChatMessage()
	}
	return nil
}

func extractEncEventResponseMessage(msg *waE2E.Message) *waE2E.EncEventResponseMessage {
	if msg == nil {
		return nil
	}
	if er := msg.GetEncEventResponseMessage(); er != nil {
		return er
	}
	if u := unwrapMessage(msg); u != nil {
		return u.GetEncEventResponseMessage()
	}
	return nil
}

// applyPinEvent persists incoming or synced in-chat pin/unpin messages.
func (m *Manager) applyPinEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	pm := extractPinInChatMessage(evt.Message)
	if pm == nil {
		return false
	}
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	targetID := strings.TrimSpace(pm.GetKey().GetID())
	if chatJID == "" || targetID == "" || m.db == nil {
		return true
	}
	var pinnedUntil int64
	if pm.GetType() == waE2E.PinInChatMessage_PIN_FOR_ALL {
		baseTS := pm.GetSenderTimestampMS() / 1000
		if baseTS <= 0 {
			baseTS = evt.Info.Timestamp.Unix()
		}
		if baseTS <= 0 {
			baseTS = time.Now().Unix()
		}
		durSecs := int64(evt.Message.GetMessageContextInfo().GetMessageAddOnDurationInSecs())
		if durSecs <= 0 {
			durSecs = 7 * 24 * 3600
		}
		pinnedUntil = baseTS + durSecs
	}
	_ = m.db.SetMessagePinned(ctx, chatJID, targetID, pinnedUntil)
	return true
}

// applyKeepEvent persists incoming or synced keep/unkeep state for disappearing messages.
func (m *Manager) applyKeepEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	km := extractKeepInChatMessage(evt.Message)
	if km == nil {
		return false
	}
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	targetID := strings.TrimSpace(km.GetKey().GetID())
	if chatJID == "" || targetID == "" || m.db == nil {
		return true
	}
	kept := km.GetKeepType() == waE2E.KeepType_KEEP_FOR_ALL
	_ = m.db.SetMessageKept(ctx, chatJID, targetID, kept)
	return true
}

func decryptEventResponseSecret(modSender types.JID, origMsgID string, origSender types.JID, origSecret, iv, ciphertext []byte) ([]byte, error) {
	useCase := make([]byte, 0, len(origMsgID)+len(origSender.String())+len(modSender.String())+len(whatsmeow.EncSecretEventResponse))
	useCase = append(useCase, origMsgID...)
	useCase = append(useCase, origSender.ToNonAD().String()...)
	useCase = append(useCase, modSender.ToNonAD().String()...)
	useCase = append(useCase, whatsmeow.EncSecretEventResponse...)

	key, err := hkdf.Key(sha256.New, origSecret, nil, string(useCase), 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	aad := fmt.Appendf(nil, "%s\x00%s", origMsgID, modSender.ToNonAD().String())
	return gcm.Open(nil, iv, ciphertext, aad)
}

func formatEventResponseType(t waE2E.EventResponseMessage_EventResponseType) string {
	switch t {
	case waE2E.EventResponseMessage_GOING:
		return "going"
	case waE2E.EventResponseMessage_NOT_GOING:
		return "not_going"
	case waE2E.EventResponseMessage_MAYBE:
		return "maybe"
	default:
		return ""
	}
}

// applyEventResponseEvent decrypts incoming/synced WhatsApp Event RSVPs and persists them in SQLite.
func (m *Manager) applyEventResponseEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	er := extractEncEventResponseMessage(evt.Message)
	if er == nil {
		return false
	}
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	evKey := er.GetEventCreationMessageKey()
	eventMsgID := strings.TrimSpace(evKey.GetID())
	if chatJID == "" || eventMsgID == "" || m.db == nil {
		return true
	}
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil || cli.Store == nil || cli.Store.MsgSecrets == nil {
		return true
	}

	var origSender types.JID
	if evKey.GetFromMe() && cli.Store.ID != nil {
		origSender = cli.Store.ID.ToNonAD()
	} else if part := strings.TrimSpace(evKey.GetParticipant()); part != "" {
		if parsed, err := types.ParseJID(part); err == nil {
			origSender = parsed.ToNonAD()
		}
	} else if evt.Info.Chat.Server == types.DefaultUserServer || evt.Info.Chat.Server == types.HiddenUserServer {
		origSender = evt.Info.Chat.ToNonAD()
	}

	secret, storedSender, sErr := cli.Store.MsgSecrets.GetMessageSecret(ctx, evt.Info.Chat, origSender, eventMsgID)
	if (sErr != nil || len(secret) != 32) && cli.Store.LID.User != "" && evKey.GetFromMe() {
		secret, storedSender, sErr = cli.Store.MsgSecrets.GetMessageSecret(ctx, evt.Info.Chat, cli.Store.LID.ToNonAD(), eventMsgID)
	}
	if sErr != nil || len(secret) != 32 {
		return true
	}

	modSender := evt.Info.Sender.ToNonAD()
	plain, dErr := decryptEventResponseSecret(modSender, eventMsgID, origSender, secret, er.GetEncIV(), er.GetEncPayload())
	if dErr != nil && !storedSender.IsEmpty() && storedSender.ToNonAD() != origSender {
		plain, dErr = decryptEventResponseSecret(modSender, eventMsgID, storedSender.ToNonAD(), secret, er.GetEncIV(), er.GetEncPayload())
	}
	if dErr != nil {
		return true
	}
	var rsvp waE2E.EventResponseMessage
	if err := proto.Unmarshal(plain, &rsvp); err != nil {
		return true
	}
	respStr := formatEventResponseType(rsvp.GetResponse())
	if respStr == "" {
		return true
	}
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, localLIDs)
	if senderJID == "" && evt.Info.IsFromMe && cli.Store.ID != nil {
		senderJID = cli.Store.ID.ToNonAD().String()
	}
	senderName := evt.Info.PushName
	if evt.Info.IsFromMe {
		senderName = "Me"
	}
	ts := rsvp.GetTimestampMS() / 1000
	if ts <= 0 {
		ts = evt.Info.Timestamp.Unix()
	}
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_ = m.db.UpsertEventResponse(ctx, db.EventResponse{
		ChatJID: chatJID, EventMsgID: eventMsgID, SenderJID: senderJID,
		SenderName: senderName, Response: respStr, Timestamp: ts,
	})
	if localLIDs == nil {
		m.EmitEvent(LiveEvent{
			Type: "event_rsvp", ChatJID: chatJID, SenderJID: senderJID, SenderName: senderName,
			FromMe: evt.Info.IsFromMe, MessageID: eventMsgID, MsgType: "event_rsvp",
			Body: respStr, Timestamp: ts,
		})
	}
	return true
}

// handleMediaRetry decrypts a phone re-upload notification, updates SQLite, and wakes any waiting DownloadMedia call.
func (m *Manager) handleMediaRetry(ctx context.Context, evt *events.MediaRetry) {
	if evt == nil || evt.MessageID == "" {
		return
	}
	chatJID := m.normalizeJID(ctx, evt.ChatID, nil)
	rawChatJID := evt.ChatID.ToNonAD().String()

	m.mu.RLock()
	var waiter *mediaRetryWaiter
	if m.mediaRetryWaiters != nil {
		if chatJID != "" {
			waiter = m.mediaRetryWaiters[mediaRetryKey(chatJID, evt.MessageID)]
		}
		if waiter == nil && rawChatJID != "" && rawChatJID != chatJID {
			waiter = m.mediaRetryWaiters[mediaRetryKey(rawChatJID, evt.MessageID)]
		}
	}
	m.mu.RUnlock()

	wakeErr := func(err error) {
		if waiter != nil {
			select {
			case waiter.ch <- mediaRetryResult{err: err}:
			default:
			}
		}
	}

	if evt.Error != nil {
		wakeErr(fmt.Errorf("phone media retry failed (code=%d)", evt.Error.Code))
		return
	}

	var mediaKey []byte
	if waiter != nil && len(waiter.mediaKey) > 0 {
		mediaKey = waiter.mediaKey
	} else if m.db != nil && chatJID != "" {
		if msg, _ := m.db.GetMessage(ctx, chatJID, evt.MessageID); msg != nil && len(msg.MediaKey) > 0 {
			mediaKey = msg.MediaKey
		} else if chatJID == "status@broadcast" {
			if st, _ := m.db.GetStatus(ctx, evt.MessageID); st != nil && len(st.MediaKey) > 0 {
				mediaKey = st.MediaKey
			}
		}
	}
	if len(mediaKey) == 0 {
		wakeErr(fmt.Errorf("missing media key for retry notification"))
		return
	}
	notif, err := whatsmeow.DecryptMediaRetryNotification(evt, mediaKey)
	if err != nil || notif == nil {
		if err == nil {
			err = fmt.Errorf("empty media retry notification")
		}
		wakeErr(fmt.Errorf("decrypt media retry notification: %w", err))
		return
	}
	if notif.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
		wakeErr(fmt.Errorf("phone media retry rejected (%s)", notif.GetResult().String()))
		return
	}
	newPath := strings.TrimSpace(notif.GetDirectPath())
	if newPath == "" {
		wakeErr(fmt.Errorf("media retry notification returned empty direct_path"))
		return
	}
	if m.db != nil && chatJID != "" {
		_ = m.db.UpdateMessageMediaDirectPath(ctx, chatJID, evt.MessageID, newPath)
	}
	if waiter != nil {
		select {
		case waiter.ch <- mediaRetryResult{directPath: newPath}:
		default:
		}
	}
}

// handleMediaRetryError wakes any waiting media retry callers immediately if whatsmeow emits a standalone MediaRetryError.
func (m *Manager) handleMediaRetryError(evt *events.MediaRetryError) {
	if evt == nil {
		return
	}
	err := fmt.Errorf("phone media retry failed (code=%d)", evt.Code)
	m.mu.RLock()
	waiters := make([]*mediaRetryWaiter, 0, len(m.mediaRetryWaiters))
	for _, w := range m.mediaRetryWaiters {
		waiters = append(waiters, w)
	}
	m.mu.RUnlock()
	for _, w := range waiters {
		select {
		case w.ch <- mediaRetryResult{err: err}:
		default:
		}
	}
}

// requestMediaRetry asks the linked phone to re-upload expired CDN media and waits briefly for the refreshed direct_path.
func (m *Manager) requestMediaRetry(ctx context.Context, cli *whatsmeow.Client, msg db.Message) (string, error) {
	if cli == nil || msg.ID == "" || len(msg.MediaKey) == 0 {
		return "", fmt.Errorf("missing media key for retry")
	}
	chatJID, err := parseTargetJID(m.resolveLID(msg.ChatJID))
	if err != nil {
		return "", err
	}
	canonicalChatJID := chatJID.ToNonAD().String()
	key := mediaRetryKey(canonicalChatJID, msg.ID)

	now := time.Now()
	m.mu.Lock()
	if m.mediaRetryAt == nil {
		m.mediaRetryAt = make(map[string]time.Time)
	}
	if last, ok := m.mediaRetryAt[key]; ok && now.Sub(last) < mediaRetryCooldown {
		m.mu.Unlock()
		return "", fmt.Errorf("media retry for %s is on cooldown (recently requested)", msg.ID)
	}
	if len(m.mediaRetryAt) > 512 {
		for k, ts := range m.mediaRetryAt {
			if now.Sub(ts) >= mediaRetryCooldown {
				delete(m.mediaRetryAt, k)
			}
		}
		if len(m.mediaRetryAt) > 512 {
			m.mediaRetryAt = make(map[string]time.Time)
		}
	}
	m.mediaRetryAt[key] = now
	m.mu.Unlock()

	senderJID := chatJID
	if msg.FromMe && cli.Store != nil && cli.Store.ID != nil {
		senderJID = cli.Store.ID.ToNonAD()
	} else if msg.SenderJID != "" {
		if parsed, pErr := parseTargetJID(m.resolveLID(msg.SenderJID)); pErr == nil {
			senderJID = parsed
		}
	}
	senderJID = m.resolveGroupParticipantForTarget(ctx, cli, chatJID, senderJID)

	w := &mediaRetryWaiter{mediaKey: msg.MediaKey, ch: make(chan mediaRetryResult, 1)}
	m.mu.Lock()
	if m.mediaRetryWaiters == nil {
		m.mediaRetryWaiters = make(map[string]*mediaRetryWaiter)
	}
	m.mediaRetryWaiters[key] = w
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		if m.mediaRetryWaiters[key] == w {
			delete(m.mediaRetryWaiters, key)
		}
		m.mu.Unlock()
	}()

	info := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     chatJID,
			Sender:   senderJID,
			IsFromMe: msg.FromMe,
			IsGroup:  chatJID.Server == types.GroupServer,
		},
		ID:        msg.ID,
		Timestamp: time.Unix(msg.Timestamp, 0),
	}
	if err := cli.SendMediaRetryReceipt(ctx, info, msg.MediaKey); err != nil {
		return "", err
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case res := <-w.ch:
		if res.err != nil {
			return "", res.err
		}
		return res.directPath, nil
	case <-timer.C:
		return "", fmt.Errorf("media retry timed out waiting for phone re-upload")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func buildContactSavePatch(target types.JID, fullName, firstName string) appstate.PatchInfo {
	fullName = strings.TrimSpace(fullName)
	firstName = strings.TrimSpace(firstName)
	if firstName == "" {
		if idx := strings.IndexByte(fullName, ' '); idx > 0 {
			firstName = fullName[:idx]
		} else {
			firstName = fullName
		}
	}
	return appstate.PatchInfo{
		Type: appstate.WAPatchCriticalUnblockLow,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexContact, target.ToNonAD().String()},
			Version: 2,
			Value: &waSyncAction.SyncActionValue{
				ContactAction: &waSyncAction.ContactAction{
					FullName:                 proto.String(fullName),
					FirstName:                proto.String(firstName),
					SaveOnPrimaryAddressbook: proto.Bool(true),
				},
			},
		}},
	}
}

func buildContactDeletePatch(target types.JID) appstate.PatchInfo {
	return appstate.PatchInfo{
		Type: appstate.WAPatchCriticalUnblockLow,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexContact, target.ToNonAD().String()},
			Version: 2,
			Value: &waSyncAction.SyncActionValue{
				ContactAction: &waSyncAction.ContactAction{
					FullName:                 proto.String(""),
					FirstName:                proto.String(""),
					SaveOnPrimaryAddressbook: proto.Bool(false),
				},
			},
		}},
	}
}

func buildUserStatusMutePatch(target types.JID, muted bool) appstate.PatchInfo {
	return appstate.PatchInfo{
		Type: appstate.WAPatchRegularHigh,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexUserStatusMute, target.ToNonAD().String()},
			Version: 1,
			Value: &waSyncAction.SyncActionValue{
				UserStatusMuteAction: &waSyncAction.UserStatusMuteAction{
					Muted: proto.Bool(muted),
				},
			},
		}},
	}
}

func buildLockChatPatch(target types.JID, locked bool) appstate.PatchInfo {
	return appstate.PatchInfo{
		Type: appstate.WAPatchRegularLow,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexLock, target.ToNonAD().String()},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				LockChatAction: &waSyncAction.LockChatAction{
					Locked: proto.Bool(locked),
				},
			},
		}},
	}
}

// displayJIDLabel formats a JID with its cached human contact/chat display name when known.
func (m *Manager) displayJIDLabel(jidStr string) string {
	if jidStr == "" || m.db == nil {
		return jidStr
	}
	if name := m.db.ChatName(jidStr); name != "" && name != jidStr {
		return name + " (" + jidStr + ")"
	}
	return jidStr
}

func parseStoredContact(body string) (name, phone string, ok bool) {
	if !strings.HasPrefix(body, "[Contact: ") || !strings.HasSuffix(body, ")]") {
		return "", "", false
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(body, "[Contact: "), ")]")
	idx := strings.LastIndex(inner, " (")
	if idx == -1 {
		return "", "", false
	}
	name = strings.TrimSpace(inner[:idx])
	digits := cleanDigits(inner[idx+2:])
	if name == "" || len(digits) < 7 {
		return "", "", false
	}
	return name, digits, true
}

func formatOrderDetails(od *types.OrderDetails) string {
	if od == nil {
		return "Order details unavailable."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Order #%s", db.RedactOTP(od.ID))
	if !od.CreatedAt.IsZero() {
		fmt.Fprintf(&b, " | created: %s", od.CreatedAt.UTC().Format("2006-01-02 15:04 UTC"))
	}
	if od.Price.Total > 0 {
		fmt.Fprintf(&b, " | total: %s %.2f", db.RedactOTP(strings.TrimSpace(od.Price.Currency)), float64(od.Price.Total)/1000.0)
	}
	if od.Price.PriceStatus != "" {
		fmt.Fprintf(&b, " (%s)", db.RedactOTP(od.Price.PriceStatus))
	}
	if len(od.Products) > 0 {
		fmt.Fprintf(&b, "\nItems (%d):", len(od.Products))
		for _, p := range od.Products {
			fmt.Fprintf(&b, "\n- %dx %s (%s %.2f)", p.Quantity, db.RedactOTP(p.Name), db.RedactOTP(strings.TrimSpace(p.Currency)), float64(p.Price)/1000.0)
		}
	}
	return db.RedactOTP(b.String())
}
