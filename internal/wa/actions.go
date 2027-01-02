package wa

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

const maxUploadBytes = 64 << 20 // 64 MiB safety ceiling

func (m *Manager) connectedClient() (*whatsmeow.Client, error) {
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil || cli.Store == nil || cli.Store.ID == nil {
		return nil, fmt.Errorf("whatsapp is not paired — call wa_pair first")
	}
	if !cli.IsConnected() {
		return nil, fmt.Errorf("whatsapp daemon is disconnected")
	}
	return cli, nil
}

// SendMedia uploads a local file (image, video, audio/voice_note, sticker, or document) and sends it.
// When viewOnce is true (supported for image, video, and audio/voice_note), the attachment is sent as view-once.
func (m *Manager) SendMedia(ctx context.Context, chatJID, filePath, caption, mediaType, replyToID string, viewOnce bool, mentions []string) (string, error) {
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
	data, realFP, err := m.safeReadUploadFile(filePath, maxUploadBytes)
	if err != nil {
		return "", err
	}
	fp := realFP

	ext := strings.ToLower(filepath.Ext(fp))
	mimeType := mime.TypeByExtension(ext)
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	if idx := strings.Index(mimeType, ";"); idx != -1 {
		mimeType = strings.TrimSpace(mimeType[:idx])
	}

	kind := strings.ToLower(strings.TrimSpace(mediaType))
	isGif := kind == "gif"
	if isGif {
		kind = "video"
	}
	if kind == "" {
		switch {
		case strings.HasPrefix(mimeType, "image/") && mimeType != "image/svg+xml":
			kind = "image"
		case strings.HasPrefix(mimeType, "video/"):
			kind = "video"
		case strings.HasPrefix(mimeType, "audio/") || mimeType == "application/ogg" || ext == ".ogg" || ext == ".opus":
			kind = "audio"
		default:
			kind = "document"
		}
	}

	if kind == "sticker" {
		if viewOnce {
			return "", fmt.Errorf("view_once is not supported for stickers")
		}
		if mimeType != "image/webp" && ext != ".webp" {
			return "", fmt.Errorf("WhatsApp stickers require a .webp image (got %s)", mimeType)
		}
		mimeType = "image/webp"
	}
	if viewOnce && kind != "image" && kind != "video" && kind != "audio" && kind != "voice_note" {
		return "", fmt.Errorf("view_once is only supported for image, video, or voice_note (got %s)", kind)
	}

	var wmType whatsmeow.MediaType
	var voiceSeconds uint32
	var voiceWaveform []byte
	var imgW, imgH uint32
	var imgThumb []byte
	voiceConverted := false
	videoMetaPath := fp
	var gifCleanup func()
	defer func() {
		if gifCleanup != nil {
			gifCleanup()
		}
	}()
	switch kind {
	case "image", "sticker":
		if kind == "image" {
			imgW, imgH, imgThumb = extractImageThumbnailAndDims(data)
		}
		wmType = whatsmeow.MediaImage
	case "video":
		if ext == ".gif" {
			isGif = true
			if mp4Bytes, mp4Path, cleanup := convertGifToMP4IfAvailable(ctx, fp); len(mp4Bytes) > 0 {
				data = mp4Bytes
				mimeType = "video/mp4"
				videoMetaPath = mp4Path
				gifCleanup = cleanup
			}
		}
		wmType = whatsmeow.MediaVideo
	case "audio", "voice_note":
		if kind == "voice_note" || viewOnce {
			vData, vMime, conv, sec, wf, vErr := prepareVoiceNoteAudio(ctx, fp, data, mimeType, ext)
			if vErr != nil {
				return "", vErr
			}
			data = vData
			mimeType = vMime
			voiceConverted = conv
			voiceSeconds = sec
			voiceWaveform = wf
		}
		wmType = whatsmeow.MediaAudio
	default:
		kind = "document"
		wmType = whatsmeow.MediaDocument
	}

	up, err := cli.Upload(ctx, data, wmType)
	if err != nil {
		return "", fmt.Errorf("whatsapp media upload failed: %w", err)
	}

	var ctxInfo *waE2E.ContextInfo
	mentionJIDs, err := m.resolveMentionJIDs(ctx, cli, target, mergeMentions(mentions, caption))
	if err != nil {
		return "", err
	}
	var origReply *db.Message
	if rt := strings.TrimSpace(replyToID); rt != "" {
		if m.db != nil {
			origReply, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), rt)
		}
		ctxInfo = m.buildReplyContextInfoForTarget(ctx, cli, target, rt, origReply)
	}
	if len(mentionJIDs) > 0 {
		if ctxInfo == nil {
			ctxInfo = &waE2E.ContextInfo{}
		}
		ctxInfo.MentionedJID = mentionJIDs
	}
	ctxInfo = m.attachChatEphemeral(target.ToNonAD().String(), ctxInfo)
	fileName := filepath.Base(fp)
	if voiceConverted {
		fileName = replaceExtWithOgg(fileName)
	}
	waMsg := buildMediaE2EMessage(kind, mimeType, fileName, caption, up, ctxInfo, viewOnce)
	applyAudioMetadata(waMsg, voiceSeconds, voiceWaveform)
	applyImageMetadata(waMsg, imgW, imgH, imgThumb)
	if kind == "video" {
		if vidMsg := extractVideoMessage(waMsg); vidMsg != nil {
			applyVideoMetadata(ctx, videoMetaPath, vidMsg)
			if isGif {
				vidMsg.GifPlayback = proto.Bool(true)
			}
		}
	}

	resp, err := cli.SendMessage(ctx, target, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp media send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	body := ""
	switch {
	case kind == "sticker":
		body = "[Sticker]"
	case viewOnce && voiceSeconds > 0:
		body = fmt.Sprintf("[view-once %s, %ds]", kind, voiceSeconds)
	case viewOnce:
		body = fmt.Sprintf("[view-once %s]", kind)
	case voiceSeconds > 0:
		body = fmt.Sprintf("[%s, %ds]", kind, voiceSeconds)
	}
	rSender, rPreview := outgoingReplyMeta(origReply)
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: kind, Body: body,
		MediaCaption: caption, MediaMime: mimeType, MediaFilename: fileName,
		MediaDirectPath: up.DirectPath, MediaKey: up.MediaKey,
		MediaEncSHA256: up.FileEncSHA256, MediaSHA256: up.FileSHA256, MediaFileLength: up.FileLength,
		ReplyToID: strings.TrimSpace(replyToID), ReplySender: rSender, ReplyPreview: rPreview,
	})
	return resp.ID, nil
}

func buildMediaE2EMessage(kind, mimeType, fileName, caption string, up whatsmeow.UploadResponse, ctxInfo *waE2E.ContextInfo, viewOnce bool) *waE2E.Message {
	var voPtr *bool
	if viewOnce {
		voPtr = proto.Bool(true)
	}
	var inner *waE2E.Message
	switch kind {
	case "image":
		inner = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Caption: proto.String(caption), Mimetype: proto.String(mimeType), ViewOnce: voPtr,
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			ContextInfo: ctxInfo,
		}}
	case "video":
		inner = &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
			Caption: proto.String(caption), Mimetype: proto.String(mimeType), ViewOnce: voPtr,
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			ContextInfo: ctxInfo,
		}}
	case "audio", "voice_note":
		ptt := kind == "voice_note" || viewOnce
		inner = &waE2E.Message{AudioMessage: &waE2E.AudioMessage{
			Mimetype: proto.String(mimeType), PTT: proto.Bool(ptt), ViewOnce: voPtr,
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			ContextInfo: ctxInfo,
		}}
	case "sticker":
		return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{
			Mimetype: proto.String("image/webp"),
			URL:      &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			ContextInfo: ctxInfo,
		}}
	default:
		return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
			Caption: proto.String(caption), Mimetype: proto.String(mimeType),
			FileName: proto.String(fileName), Title: proto.String(fileName),
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
			FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			ContextInfo: ctxInfo,
		}}
	}
	if !viewOnce {
		return inner
	}
	if kind == "audio" || kind == "voice_note" {
		return &waE2E.Message{ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{Message: inner}}
	}
	return &waE2E.Message{ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: inner}}
}

// SendButtonReply responds to a WhatsApp Business template button, interactive quick-reply,
// ButtonsMessage button, or ListMessage menu row (e.g. clicking "Stop promotions").
func (m *Manager) SendButtonReply(ctx context.Context, chatJID, replyToID, buttonID, buttonText string) (string, error) {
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
	buttonID = strings.TrimSpace(buttonID)
	buttonText = strings.TrimSpace(buttonText)
	if buttonID == "" && buttonText == "" {
		return "", fmt.Errorf("button_id or button_text is required")
	}
	if buttonID == "" {
		buttonID = buttonText
	}
	if buttonText == "" {
		buttonText = buttonID
	}

	var orig *db.Message
	var ctxInfo *waE2E.ContextInfo
	if rt := strings.TrimSpace(replyToID); rt != "" {
		if m.db != nil {
			orig, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), rt)
		}
		ctxInfo = m.buildReplyContextInfoForTarget(ctx, cli, target, rt, orig)
	}

	var waMsg *waE2E.Message
	var storedBody string
	switch {
	case orig != nil && strings.Contains(orig.Body, "[Row:"):
		waMsg = &waE2E.Message{
			ListResponseMessage: &waE2E.ListResponseMessage{
				Title:    proto.String(buttonText),
				ListType: waE2E.ListResponseMessage_SINGLE_SELECT.Enum(),
				SingleSelectReply: &waE2E.ListResponseMessage_SingleSelectReply{
					SelectedRowID: proto.String(buttonID),
				},
				ContextInfo: ctxInfo,
			},
		}
		storedBody = fmt.Sprintf("[List reply: %s (id:%s)]", buttonText, buttonID)
	case orig != nil && strings.Contains(orig.Body, "[Buttons]"):
		waMsg = &waE2E.Message{
			ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{
				SelectedButtonID: proto.String(buttonID),
				Response:         &waE2E.ButtonsResponseMessage_SelectedDisplayText{SelectedDisplayText: buttonText},
				Type:             waE2E.ButtonsResponseMessage_DISPLAY_TEXT.Enum(),
				ContextInfo:      ctxInfo,
			},
		}
		storedBody = fmt.Sprintf("[Button reply: %s (id:%s)]", buttonText, buttonID)
	default:
		waMsg = &waE2E.Message{
			TemplateButtonReplyMessage: &waE2E.TemplateButtonReplyMessage{
				SelectedID:          proto.String(buttonID),
				SelectedDisplayText: proto.String(buttonText),
				SelectedIndex:       proto.Uint32(0),
				ContextInfo:         ctxInfo,
			},
		}
		storedBody = fmt.Sprintf("[Button reply: %s (id:%s)]", buttonText, buttonID)
	}

	resp, err := cli.SendMessage(ctx, target, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp button reply failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	rSender, rPreview := outgoingReplyMeta(orig)
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "text", Body: storedBody,
		ReplyToID: strings.TrimSpace(replyToID), ReplySender: rSender, ReplyPreview: rPreview,
	})
	return resp.ID, nil
}

// buildVCard constructs a WhatsApp-compatible vCard 3.0 payload with waid for direct chat links.
func buildVCard(name, phone, org string) (vcard string, digits string, err error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", "", fmt.Errorf("contact_name is required")
	}
	digits = cleanDigits(phone)
	if len(digits) < 7 {
		return "", "", fmt.Errorf("contact_phone must include full international digits (got %q)", phone)
	}
	esc := func(s string) string {
		s = strings.ReplaceAll(s, "\r", " ")
		s = strings.ReplaceAll(s, "\n", " ")
		s = strings.ReplaceAll(s, ";", `\;`)
		return strings.TrimSpace(s)
	}
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\nVERSION:3.0\n")
	fmt.Fprintf(&b, "FN:%s\n", esc(name))
	fmt.Fprintf(&b, "N:;%s;;;\n", esc(name))
	if o := esc(org); o != "" {
		fmt.Fprintf(&b, "ORG:%s;\n", o)
	}
	fmt.Fprintf(&b, "TEL;type=CELL;type=VOICE;waid=%s:+%s\n", digits, digits)
	b.WriteString("END:VCARD")
	return b.String(), digits, nil
}

// SendContact sends a WhatsApp contact card (vCard 3.0).
func (m *Manager) SendContact(ctx context.Context, chatJID, contactName, contactPhone, contactOrg, replyToID string) (string, error) {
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
	vcard, digits, err := buildVCard(contactName, contactPhone, contactOrg)
	if err != nil {
		return "", err
	}
	var ctxInfo *waE2E.ContextInfo
	var origContactReply *db.Message
	if rt := strings.TrimSpace(replyToID); rt != "" {
		if m.db != nil {
			origContactReply, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), rt)
		}
		ctxInfo = m.buildReplyContextInfoForTarget(ctx, cli, target, rt, origContactReply)
	}
	ctxInfo = m.attachChatEphemeral(target.ToNonAD().String(), ctxInfo)
	name := strings.TrimSpace(contactName)
	msg := &waE2E.Message{ContactMessage: &waE2E.ContactMessage{
		DisplayName: proto.String(name),
		Vcard:       proto.String(vcard),
		ContextInfo: ctxInfo,
	}}
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp contact send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	rSender, rPreview := outgoingReplyMeta(origContactReply)
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "contact",
		Body:      fmt.Sprintf("[Contact: %s (+%s)]", name, digits),
		ReplyToID: strings.TrimSpace(replyToID), ReplySender: rSender, ReplyPreview: rPreview,
	})
	return resp.ID, nil
}

func parseStoredLocation(body string) (name string, lat, lon float64, ok bool) {
	if !strings.HasPrefix(body, "[Location: ") || !strings.HasSuffix(body, ")]") {
		return "", 0, 0, false
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(body, "[Location: "), ")]")
	idx := strings.LastIndex(inner, " (")
	if idx == -1 {
		return "", 0, 0, false
	}
	name = strings.TrimSpace(inner[:idx])
	parts := strings.Split(inner[idx+2:], ",")
	if len(parts) != 2 {
		return "", 0, 0, false
	}
	lat, err1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	lon, err2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
	if err1 != nil || err2 != nil {
		return "", 0, 0, false
	}
	return name, lat, lon, true
}

// ForwardMessage forwards an existing synced message (text, media, sticker, or location)
// to another chat with WhatsApp's native forwarded indicator.
func (m *Manager) ForwardMessage(ctx context.Context, fromChatJID, msgID, toChatJID, mediaDir string) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	fromTarget, err := parseTargetJID(m.resolveLID(fromChatJID))
	if err != nil {
		return "", err
	}
	toTarget, err := parseTargetJID(m.resolveLID(toChatJID))
	if err != nil {
		return "", err
	}
	if err := m.checkNotBlocked(fromChatJID, fromTarget.ToNonAD().String()); err != nil {
		return "", err
	}
	if err := m.checkSendAllowed(toChatJID, toTarget.ToNonAD().String()); err != nil {
		return "", err
	}
	m.ensureRecipientLID(ctx, cli, toTarget)
	msgID = strings.TrimSpace(msgID)
	if msgID == "" {
		return "", fmt.Errorf("forward_message_id is required")
	}
	if m.db == nil {
		return "", fmt.Errorf("local message store unavailable")
	}
	orig, err := m.db.GetMessage(ctx, fromTarget.ToNonAD().String(), msgID)
	if err != nil {
		return "", fmt.Errorf("lookup source message: %w", err)
	}
	if orig == nil {
		return "", fmt.Errorf("message %q not found in %s", msgID, fromTarget.ToNonAD().String())
	}
	if orig.MsgType == "deleted" {
		return "", fmt.Errorf("cannot forward deleted message %q", msgID)
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(orig.Body)), "[view-once") {
		return "", fmt.Errorf("cannot forward view-once message %q (WhatsApp prohibits forwarding view-once media)", msgID)
	}

	fwdCtx := m.attachChatEphemeral(toTarget.ToNonAD().String(), &waE2E.ContextInfo{
		IsForwarded:     proto.Bool(true),
		ForwardingScore: proto.Uint32(1),
	})

	switch orig.MsgType {
	case "image", "video", "audio", "voice_note", "document", "sticker":
		dlPath, data, dErr := m.DownloadMedia(ctx, *orig, mediaDir)
		if dErr != nil {
			return "", fmt.Errorf("download source media for forward: %w", dErr)
		}
		// Always read full-resolution original from disk when saved (DownloadMedia returns a downscaled preview for HD photos).
		if dlPath != "" {
			var rErr error
			data, rErr = os.ReadFile(dlPath)
			if rErr != nil {
				return "", fmt.Errorf("read downloaded source media for forward: %w", rErr)
			}
		}
		var wmType whatsmeow.MediaType
		switch orig.MsgType {
		case "image", "sticker":
			wmType = whatsmeow.MediaImage
		case "video":
			wmType = whatsmeow.MediaVideo
		case "audio", "voice_note":
			wmType = whatsmeow.MediaAudio
		default:
			wmType = whatsmeow.MediaDocument
		}
		up, uErr := cli.Upload(ctx, data, wmType)
		if uErr != nil {
			return "", fmt.Errorf("upload forwarded media: %w", uErr)
		}
		mimeType := firstNonEmpty(orig.MediaMime, http.DetectContentType(data))
		fileName := firstNonEmpty(orig.MediaFilename, "forwarded")
		waMsg := buildMediaE2EMessage(orig.MsgType, mimeType, fileName, orig.MediaCaption, up, fwdCtx, false)
		if orig.MsgType == "image" {
			w, h, thumb := extractImageThumbnailAndDims(data)
			applyImageMetadata(waMsg, w, h, thumb)
		} else if orig.MsgType == "video" && dlPath != "" {
			applyVideoMetadata(ctx, dlPath, extractVideoMessage(waMsg))
		} else if orig.MsgType == "voice_note" && isOggOpus(data) {
			secs, pageSizes := parseOggOpusDuration(data)
			applyAudioMetadata(waMsg, secs, computeFallbackWaveform(pageSizes))
		}
		resp, sErr := cli.SendMessage(ctx, toTarget, waMsg)
		if sErr != nil {
			return "", fmt.Errorf("whatsapp forward failed: %w", sErr)
		}
		ts := resp.Timestamp.Unix()
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		_ = m.db.UpsertMessage(ctx, db.Message{
			ChatJID: toTarget.ToNonAD().String(), ID: resp.ID,
			SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
			FromMe: true, Timestamp: ts, MsgType: orig.MsgType, Body: orig.Body,
			MediaCaption: orig.MediaCaption, MediaMime: mimeType, MediaFilename: orig.MediaFilename,
			MediaDirectPath: up.DirectPath, MediaKey: up.MediaKey,
			MediaEncSHA256: up.FileEncSHA256, MediaSHA256: up.FileSHA256, MediaFileLength: up.FileLength,
		})
		return resp.ID, nil

	case "contact":
		if cName, cDigits, ok := parseStoredContact(orig.Body); ok {
			if vcard, _, vErr := buildVCard(cName, cDigits, ""); vErr == nil {
				waMsg := &waE2E.Message{ContactMessage: &waE2E.ContactMessage{
					DisplayName: proto.String(cName),
					Vcard:       proto.String(vcard),
					ContextInfo: fwdCtx,
				}}
				resp, sErr := cli.SendMessage(ctx, toTarget, waMsg)
				if sErr != nil {
					return "", fmt.Errorf("whatsapp contact forward failed: %w", sErr)
				}
				ts := resp.Timestamp.Unix()
				if ts <= 0 {
					ts = time.Now().Unix()
				}
				_ = m.db.UpsertMessage(ctx, db.Message{
					ChatJID: toTarget.ToNonAD().String(), ID: resp.ID,
					SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
					FromMe: true, Timestamp: ts, MsgType: "contact", Body: orig.Body,
				})
				return resp.ID, nil
			}
		}

	case "location":
		if name, lat, lon, ok := parseStoredLocation(orig.Body); ok {
			waMsg := &waE2E.Message{LocationMessage: &waE2E.LocationMessage{
				DegreesLatitude:  proto.Float64(lat),
				DegreesLongitude: proto.Float64(lon),
				Name:             proto.String(name),
				ContextInfo:      fwdCtx,
			}}
			resp, sErr := cli.SendMessage(ctx, toTarget, waMsg)
			if sErr != nil {
				return "", fmt.Errorf("whatsapp location forward failed: %w", sErr)
			}
			ts := resp.Timestamp.Unix()
			if ts <= 0 {
				ts = time.Now().Unix()
			}
			_ = m.db.UpsertMessage(ctx, db.Message{
				ChatJID: toTarget.ToNonAD().String(), ID: resp.ID,
				SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
				FromMe: true, Timestamp: ts, MsgType: "location", Body: orig.Body,
			})
			return resp.ID, nil
		}
	}

	text := firstNonEmpty(orig.Body, orig.MediaCaption, orig.MediaFilename)
	if text == "" {
		return "", fmt.Errorf("source message %q has no forwardable text or media", msgID)
	}
	waMsg := &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text:        proto.String(text),
		ContextInfo: fwdCtx,
	}}
	resp, err := cli.SendMessage(ctx, toTarget, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp text forward failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: toTarget.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "text", Body: text,
	})
	return resp.ID, nil
}

// SendLocation sends a WhatsApp location pin (optionally quoting replyToID).
func (m *Manager) SendLocation(ctx context.Context, chatJID string, lat, lon float64, name, address, replyToID string) (string, error) {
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
	var ctxInfo *waE2E.ContextInfo
	var origReply *db.Message
	if rt := strings.TrimSpace(replyToID); rt != "" {
		if m.db != nil {
			origReply, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), rt)
		}
		ctxInfo = m.buildReplyContextInfoForTarget(ctx, cli, target, rt, origReply)
	}
	ctxInfo = m.attachChatEphemeral(target.ToNonAD().String(), ctxInfo)
	msg := &waE2E.Message{LocationMessage: &waE2E.LocationMessage{
		DegreesLatitude:  proto.Float64(lat),
		DegreesLongitude: proto.Float64(lon),
		Name:             proto.String(strings.TrimSpace(name)),
		Address:          proto.String(strings.TrimSpace(address)),
		ContextInfo:      ctxInfo,
	}}
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp location send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	body := fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(name, address, "pin"), lat, lon)
	rSender, rPreview := outgoingReplyMeta(origReply)
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "location", Body: body,
		ReplyToID: strings.TrimSpace(replyToID), ReplySender: rSender, ReplyPreview: rPreview,
	})
	return resp.ID, nil
}

// SendPoll creates and sends a native WhatsApp poll.
func (m *Manager) SendPoll(ctx context.Context, chatJID, question string, options []string, maxChoices int) (string, error) {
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
	question = strings.TrimSpace(question)
	if question == "" || len(options) < 2 {
		return "", fmt.Errorf("poll requires a question and at least 2 options")
	}
	if maxChoices <= 0 || maxChoices > len(options) {
		maxChoices = 1
	}
	msg := cli.BuildPollCreation(question, options, maxChoices)
	if pm := msg.GetPollCreationMessage(); pm != nil {
		pm.ContextInfo = m.attachChatEphemeral(target.ToNonAD().String(), pm.GetContextInfo())
	}
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp poll send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_ = m.db.UpsertBatch(ctx, db.Batch{
		Messages: []db.Message{{
			ChatJID: target.ToNonAD().String(), ID: resp.ID,
			SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
			FromMe: true, Timestamp: ts, MsgType: "poll",
			Body: fmt.Sprintf("[Poll: %s (%s)]", question, strings.Join(options, " / ")),
		}},
		Polls: []db.Poll{{
			ChatJID:    target.ToNonAD().String(),
			MsgID:      resp.ID,
			Question:   question,
			Options:    options,
			MaxChoices: maxChoices,
			CreatorJID: cli.Store.ID.ToNonAD().String(),
		}},
	})
	return resp.ID, nil
}

func matchPollOptions(available, requested []string, maxChoices int) ([]string, error) {
	if len(requested) == 0 {
		return nil, nil
	}
	matched := make([]string, 0, len(requested))
	seen := make(map[string]bool, len(requested))
	for _, raw := range requested {
		req := strings.TrimSpace(raw)
		if req == "" {
			continue
		}
		picked := req
		if len(available) > 0 {
			found := ""
			for _, opt := range available {
				if opt == req {
					found = opt
					break
				}
			}
			if found == "" {
				for _, opt := range available {
					if strings.EqualFold(strings.TrimSpace(opt), req) {
						found = opt
						break
					}
				}
			}
			if found == "" {
				return nil, fmt.Errorf("option %q does not match poll options (%s)", req, strings.Join(available, " / "))
			}
			picked = found
		}
		if !seen[picked] {
			seen[picked] = true
			matched = append(matched, picked)
		}
	}
	if maxChoices > 0 && len(matched) > maxChoices {
		return nil, fmt.Errorf("poll allows at most %d selection(s), got %d", maxChoices, len(matched))
	}
	return matched, nil
}

// VotePoll casts or updates your vote on an existing WhatsApp poll.
// Pass an empty options slice to retract your vote.
func (m *Manager) VotePoll(ctx context.Context, chatJID, pollMsgID string, options []string) (string, error) {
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
	pollMsgID = strings.TrimSpace(pollMsgID)
	if pollMsgID == "" {
		return "", fmt.Errorf("poll_message_id is required")
	}
	canonical := target.ToNonAD().String()

	var poll *db.Poll
	var orig *db.Message
	if m.db != nil {
		poll, _ = m.db.GetPoll(ctx, canonical, pollMsgID)
		orig, _ = m.db.GetMessage(ctx, canonical, pollMsgID)
	}
	var avail []string
	maxChoices := 0
	if poll != nil {
		avail = poll.Options
		maxChoices = poll.MaxChoices
	}
	matched, err := matchPollOptions(avail, options, maxChoices)
	if err != nil {
		return "", err
	}

	ownPN := cli.Store.ID.ToNonAD()
	ownLID := cli.Store.LID.ToNonAD()
	rawCreator := resolveReactionSender(target, ownPN, orig)
	if poll != nil && strings.TrimSpace(poll.CreatorJID) != "" {
		if parsed, pErr := types.ParseJID(poll.CreatorJID); pErr == nil && !parsed.IsEmpty() {
			rawCreator = parsed.ToNonAD()
		}
	}
	creator := m.resolveGroupParticipantForTarget(ctx, cli, target, rawCreator)
	if cli.Store != nil && cli.Store.MsgSecrets != nil {
		candidates := []types.JID{creator}
		if rawCreator != creator {
			candidates = append(candidates, rawCreator)
		}
		if !ownLID.IsEmpty() && (rawCreator == ownPN || creator == ownPN) && creator != ownLID {
			candidates = append(candidates, ownLID)
		}
		for _, cand := range candidates {
			if secret, actualSender, sErr := cli.Store.MsgSecrets.GetMessageSecret(ctx, target, cand, pollMsgID); sErr == nil && secret != nil {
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
	isFromMe := (orig != nil && orig.FromMe) || creator == ownPN || (!ownLID.IsEmpty() && creator == ownLID)

	pollInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     target,
			Sender:   creator,
			IsFromMe: isFromMe,
			IsGroup:  target.Server == types.GroupServer,
		},
		ID: pollMsgID,
	}
	voteMsg, err := cli.BuildPollVote(ctx, pollInfo, matched)
	if err != nil {
		return "", fmt.Errorf("build poll vote failed: %w", err)
	}
	resp, err := cli.SendMessage(ctx, target, voteMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp poll vote failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	if m.db != nil {
		_ = m.db.UpsertPollVote(ctx, db.PollVote{
			ChatJID:   canonical,
			PollMsgID: pollMsgID,
			VoterJID:  ownPN.String(),
			VoterName: "Me",
			Selected:  matched,
			UpdatedAt: ts,
		})
	}
	return resp.ID, nil
}

// EditMessage edits one of your previously sent text messages (within WhatsApp's 15-minute window),
// preserving optional @mentions (resolved LID-safely with privacy firewall enforcement).
func (m *Manager) EditMessage(ctx context.Context, chatJID, msgID, newBody string, mentions []string) (string, error) {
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
	msgID = strings.TrimSpace(msgID)
	newBody = strings.TrimSpace(newBody)
	if msgID == "" || newBody == "" {
		return "", fmt.Errorf("edit_message_id and body are required")
	}
	mentionJIDs, err := m.resolveMentionJIDs(ctx, cli, target, mergeMentions(mentions, newBody))
	if err != nil {
		return "", err
	}
	var orig *db.Message
	if m.db != nil {
		orig, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), msgID)
	}
	payload := buildEditPayload(orig, newBody, mentionJIDs)
	editMsg := cli.BuildEdit(target, msgID, payload)
	resp, err := cli.SendMessage(ctx, target, editMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp edit failed: %w", err)
	}
	_ = m.db.UpdateMessageBody(ctx, target.ToNonAD().String(), msgID, newBody)
	return resp.ID, nil
}

// buildEditPayload constructs the appropriate E2E edit message for either plain text
// or an image/video/document caption (preserving original media pointers when known).
func buildEditPayload(orig *db.Message, newBody string, mentionJIDs []string) *waE2E.Message {
	var ci *waE2E.ContextInfo
	if len(mentionJIDs) > 0 {
		ci = &waE2E.ContextInfo{MentionedJID: mentionJIDs}
	}
	if orig != nil && orig.MediaDirectPath != "" && len(orig.MediaKey) > 0 {
		switch orig.MsgType {
		case "image":
			return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
				Caption: proto.String(newBody), Mimetype: proto.String(firstNonEmpty(orig.MediaMime, "image/jpeg")),
				DirectPath: proto.String(orig.MediaDirectPath), MediaKey: orig.MediaKey,
				FileEncSHA256: orig.MediaEncSHA256, FileSHA256: orig.MediaSHA256, FileLength: proto.Uint64(orig.MediaFileLength),
				ContextInfo: ci,
			}}
		case "video":
			return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
				Caption: proto.String(newBody), Mimetype: proto.String(firstNonEmpty(orig.MediaMime, "video/mp4")),
				DirectPath: proto.String(orig.MediaDirectPath), MediaKey: orig.MediaKey,
				FileEncSHA256: orig.MediaEncSHA256, FileSHA256: orig.MediaSHA256, FileLength: proto.Uint64(orig.MediaFileLength),
				ContextInfo: ci,
			}}
		case "document":
			fn := firstNonEmpty(orig.MediaFilename, "document")
			return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
				Caption: proto.String(newBody), Mimetype: proto.String(firstNonEmpty(orig.MediaMime, "application/octet-stream")),
				FileName: proto.String(fn), Title: proto.String(fn),
				DirectPath: proto.String(orig.MediaDirectPath), MediaKey: orig.MediaKey,
				FileEncSHA256: orig.MediaEncSHA256, FileSHA256: orig.MediaSHA256, FileLength: proto.Uint64(orig.MediaFileLength),
				ContextInfo: ci,
			}}
		}
	}
	if ci != nil {
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text:        proto.String(newBody),
			ContextInfo: ci,
		}}
	}
	return &waE2E.Message{Conversation: proto.String(newBody)}
}

// RevokeMessage deletes a previously sent message for everyone (or, as group admin, deletes any member's message).
func (m *Manager) RevokeMessage(ctx context.Context, chatJID, msgID string) (string, error) {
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
	msgID = strings.TrimSpace(msgID)
	if msgID == "" {
		return "", fmt.Errorf("delete_message_id is required")
	}
	canonical := target.ToNonAD().String()
	var resp whatsmeow.SendResponse
	if target.Server == types.GroupServer && m.db != nil {
		if orig, _ := m.db.GetMessage(ctx, canonical, msgID); orig != nil && !orig.FromMe && strings.TrimSpace(orig.SenderJID) != "" {
			if sender, sErr := parseTargetJID(m.resolveLID(orig.SenderJID)); sErr == nil && !sender.IsEmpty() {
				sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
				revokeMsg := cli.BuildRevoke(target, sender, msgID)
				resp, err = cli.SendMessage(ctx, target, revokeMsg)
				if err != nil {
					return "", fmt.Errorf("group admin delete/revoke failed: %w", err)
				}
				_ = m.db.MarkMessageDeleted(ctx, canonical, msgID)
				return resp.ID, nil
			}
		}
	}
	resp, err = cli.RevokeMessage(ctx, target, msgID)
	if err != nil {
		return "", fmt.Errorf("whatsapp delete/revoke failed: %w", err)
	}
	_ = m.db.MarkMessageDeleted(ctx, canonical, msgID)
	return resp.ID, nil
}

const maxInlineDownloadBytes = 512 * 1024

func isDownscalableImageAttachment(msg db.Message) bool {
	mimeLow := strings.ToLower(strings.TrimSpace(msg.MediaMime))
	if mimeLow == "image/svg+xml" || mimeLow == "image/webp" {
		return false
	}
	return msg.MsgType == "image" || strings.HasPrefix(mimeLow, "image/")
}

func inlineMediaBytesForFile(outPath string, size int64, msg db.Message) []byte {
	inlineCap := maxInlineDownloadBytesFromEnv()
	if size <= inlineCap {
		if data, err := os.ReadFile(outPath); err == nil {
			return data
		}
		return nil
	}
	if isDownscalableImageAttachment(msg) {
		previewCap := int64(inlinePreviewDefaultBytes)
		if inlineCap < previewCap {
			previewCap = inlineCap
		}
		return generateInlineImagePreview(outPath, int(previewCap))
	}
	return nil
}

// DownloadMedia decrypts and downloads an attachment from WhatsApp CDN into destDir,
// streaming straight to disk without buffering large media in RAM. Small attachments
// (<=512 KiB or WACONNECT_MAX_INLINE_MEDIA_KB) are returned inline; oversized HD photos
// return a downscaled JPEG preview inline while preserving the full-res file on disk.
func (m *Manager) DownloadMedia(ctx context.Context, msg db.Message, destDir string) (string, []byte, error) {
	outPath := mediaFilePath(destDir, msg.ChatJID, msg.ID, msg.MediaFilename, msg.MediaMime, msg.MsgType)
	if info, err := os.Stat(outPath); err == nil && !info.IsDir() && info.Size() > 0 &&
		(msg.MediaFileLength == 0 || info.Size() == int64(msg.MediaFileLength)) {
		return outPath, inlineMediaBytesForFile(outPath, info.Size(), msg), nil
	}

	cli, err := m.connectedClient()
	if err != nil {
		return "", nil, err
	}
	if msg.MediaDirectPath == "" || len(msg.MediaKey) == 0 {
		return "", nil, fmt.Errorf("media download metadata not stored for message %q (only messages synced on v0.6.0+ carry decryption keys)", msg.ID)
	}
	if msg.MediaFileLength > maxUploadBytes {
		return "", nil, fmt.Errorf("media attachment %q exceeds 64 MiB download limit (%d bytes)", msg.ID, msg.MediaFileLength)
	}
	var mt whatsmeow.MediaType
	var mms string
	switch msg.MsgType {
	case "image", "sticker":
		mt, mms = whatsmeow.MediaImage, "image"
	case "video":
		mt, mms = whatsmeow.MediaVideo, "video"
	case "audio", "voice_note":
		mt, mms = whatsmeow.MediaAudio, "audio"
	case "template":
		switch {
		case strings.HasPrefix(msg.MediaMime, "image/"):
			mt, mms = whatsmeow.MediaImage, "image"
		case strings.HasPrefix(msg.MediaMime, "video/"):
			mt, mms = whatsmeow.MediaVideo, "video"
		case strings.HasPrefix(msg.MediaMime, "audio/"):
			mt, mms = whatsmeow.MediaAudio, "audio"
		default:
			mt, mms = whatsmeow.MediaDocument, "document"
		}
	default:
		mt, mms = whatsmeow.MediaDocument, "document"
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
		return "", nil, err
	}
	tf, err := os.CreateTemp(filepath.Dir(outPath), ".wac-dl-*.tmp")
	if err != nil {
		return "", nil, err
	}
	tmpPath := tf.Name()
	dlErr := cli.DownloadMediaWithPathToFile(ctx, msg.MediaDirectPath, msg.MediaEncSHA256, msg.MediaSHA256, msg.MediaKey, mt, mms, len(msg.MediaSHA256) == 0, tf)
	if dlErr != nil && (errors.Is(dlErr, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(dlErr, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(dlErr, whatsmeow.ErrMediaDownloadFailedWith410)) {
		if newPath, rErr := m.requestMediaRetry(ctx, cli, msg); rErr == nil && newPath != "" {
			_ = tf.Truncate(0)
			_, _ = tf.Seek(0, 0)
			dlErr = cli.DownloadMediaWithPathToFile(ctx, newPath, msg.MediaEncSHA256, msg.MediaSHA256, msg.MediaKey, mt, mms, len(msg.MediaSHA256) == 0, tf)
		}
	}
	if dlErr != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return "", nil, fmt.Errorf("whatsapp media download failed: %w", dlErr)
	}
	fi, statErr := tf.Stat()
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", nil, err
	}
	if statErr == nil && fi.Size() > maxUploadBytes {
		_ = os.Remove(tmpPath)
		return "", nil, fmt.Errorf("media attachment %q exceeds 64 MiB download limit (%d bytes)", msg.ID, fi.Size())
	}
	_ = os.Chmod(tmpPath, 0o600)
	if err := os.Rename(tmpPath, outPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", nil, err
	}
	if statErr == nil {
		return outPath, inlineMediaBytesForFile(outPath, fi.Size(), msg), nil
	}
	return outPath, nil, nil
}

// ManageChat handles chat state, account & call controls (mark read/unread, archive, mute, pin, star, disappearing, typing, profile_pic, check_whatsapp, blocklist, block_contact, unblock_contact, set_about, call_reject).
func (m *Manager) ManageChat(ctx context.Context, req ManageChatReq) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "check_whatsapp":
		if len(req.Phones) == 0 {
			return "", fmt.Errorf("phones[] is required for check_whatsapp")
		}
		norm := make([]string, 0, len(req.Phones))
		for _, p := range req.Phones {
			d := cleanDigits(p)
			if d != "" {
				if err := m.checkNotBlocked(p, d, d+"@s.whatsapp.net"); err != nil {
					return "", err
				}
				norm = append(norm, "+"+d)
			}
		}
		if len(norm) == 0 {
			return "", fmt.Errorf("no valid phone numbers provided for check_whatsapp")
		}
		res, err := cli.IsOnWhatsApp(ctx, norm)
		if err != nil {
			return "", fmt.Errorf("check_whatsapp failed: %w", err)
		}
		var b strings.Builder
		b.WriteString("WhatsApp registration check:")
		for _, r := range res {
			status := "not registered"
			if r.IsIn {
				status = "registered (" + r.JID.ToNonAD().String() + ")"
			}
			fmt.Fprintf(&b, "\n- %s: %s", r.Query, status)
		}
		return b.String(), nil

	case "blocklist":
		bl, err := cli.GetBlocklist(ctx, "")
		if err != nil {
			return "", fmt.Errorf("blocklist failed: %w", err)
		}
		if bl == nil || len(bl.Items) == 0 {
			return "WhatsApp blocklist is empty (0 contacts).", nil
		}
		var visible []string
		for _, item := range bl.Items {
			jid := item.PN
			if jid.IsEmpty() {
				jid = item.LID
			}
			jidStr := m.normalizeJID(ctx, jid, nil)
			if jidStr == "" {
				jidStr = jid.String()
			}
			if m.db != nil && (m.db.IsBlocked(jidStr) || m.db.IsBlocked(jid.ToNonAD().String())) {
				continue
			}
			visible = append(visible, m.displayJIDLabel(jidStr))
		}
		if len(visible) == 0 {
			return "WhatsApp blocklist is empty (0 visible contacts).", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "WhatsApp blocklist (%d):", len(visible))
		for _, lbl := range visible {
			fmt.Fprintf(&b, "\n- %s", lbl)
		}
		return b.String(), nil

	case "contacts_list":
		if m.db == nil {
			return "No contacts store available.", nil
		}
		lim := req.Limit
		if lim <= 0 || lim > 200 {
			lim = 50
		}
		contacts := m.db.ListContacts(ctx, firstNonEmpty(req.Text, req.Name), lim)
		if len(contacts) == 0 {
			return "No synced contacts matched.", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Synced contacts (%d):", len(contacts))
		for _, ct := range contacts {
			tag := ""
			if ct.BusinessName != "" {
				tag = " [biz]"
			}
			fmt.Fprintf(&b, "\n- %s (%s)%s", ct.DisplayName(), ct.JID, tag)
		}
		return b.String(), nil

	case "set_presence":
		val := strings.ToLower(strings.TrimSpace(firstNonEmpty(req.Text, req.Duration, req.Name)))
		var p types.Presence
		switch val {
		case "", "available", "online":
			p = types.PresenceAvailable
		case "unavailable", "offline":
			p = types.PresenceUnavailable
		default:
			return "", fmt.Errorf("invalid presence %q (use 'available'/'online' or 'unavailable'/'offline')", val)
		}
		if err := cli.SendPresence(ctx, p); err != nil {
			return "", fmt.Errorf("set_presence failed: %w", err)
		}
		return fmt.Sprintf("Updated your WhatsApp presence to %s", p), nil

	case "order_details":
		if m.db != nil && m.db.FirewallMode() == db.FirewallModeAllowlist {
			return "", fmt.Errorf("order_details is blocked in allowlist firewall mode")
		}
		if rawChat := strings.TrimSpace(req.ChatJID); rawChat != "" {
			if err := m.checkNotBlocked(rawChat, m.resolveLID(rawChat)); err != nil {
				return "", err
			}
		}
		orderID := firstNonEmpty(req.MessageID, req.Name)
		token := strings.TrimSpace(req.Text)
		if orderID == "" || token == "" {
			return "", fmt.Errorf("message_id (order_id) and text (order token base64) are required for order_details")
		}
		od, err := cli.GetOrderDetails(ctx, orderID, token)
		if err != nil {
			return "", fmt.Errorf("order_details failed: %w", err)
		}
		return formatOrderDetails(od), nil

	case "set_about":
		about := strings.TrimSpace(req.Text)
		if about == "" {
			return "", fmt.Errorf("text is required for set_about")
		}
		if err := cli.SetStatusMessage(ctx, types.SetStatusInput{Text: &about}); err != nil {
			return "", fmt.Errorf("set_about failed: %w", err)
		}
		return fmt.Sprintf("Updated WhatsApp About text to %q", about), nil

	case "set_push_name":
		pushName := firstNonEmpty(req.Name, req.Text)
		if pushName == "" {
			return "", fmt.Errorf("name (or text) is required for set_push_name")
		}
		if err := m.sendAppState(ctx, cli, appstate.BuildSettingPushName(pushName)); err != nil {
			return "", fmt.Errorf("set_push_name failed: %w", err)
		}
		m.mu.Lock()
		m.pushName = pushName
		m.mu.Unlock()
		return fmt.Sprintf("Updated your WhatsApp display name to %q", pushName), nil

	case "default_disappearing":
		timer, dErr := parseDisappearingTimer(firstNonEmpty(req.Duration, req.Text))
		if dErr != nil {
			return "", dErr
		}
		if err := cli.SetDefaultDisappearingTimer(ctx, timer); err != nil {
			return "", fmt.Errorf("default_disappearing failed: %w", err)
		}
		return fmt.Sprintf("Set default disappearing timer for new chats to %s", firstNonEmpty(req.Duration, req.Text, "off")), nil

	case "contact_qr_link":
		link, err := cli.GetContactQRLink(ctx, req.ResetInvite)
		if err != nil {
			return "", fmt.Errorf("contact_qr_link failed: %w", err)
		}
		return fmt.Sprintf("Your WhatsApp contact QR link: %s", link), nil

	case "resolve_link":
		raw := firstNonEmpty(req.Text, req.Name)
		code := extractInviteCode(raw)
		if code == "" {
			return "", fmt.Errorf("text (wa.me/qr/<code> or wa.me/message/<code> URL or code) is required for resolve_link")
		}
		low := strings.ToLower(raw)
		if strings.Contains(low, "/message/") {
			biz, bErr := cli.ResolveBusinessMessageLink(ctx, code)
			if bErr != nil {
				return "", fmt.Errorf("resolve business link failed: %w", bErr)
			}
			targetJID := m.normalizeJID(ctx, biz.JID, nil)
			if err := m.checkNotBlocked(targetJID, biz.JID.ToNonAD().String()); err != nil {
				return "", err
			}
			var b strings.Builder
			fmt.Fprintf(&b, "Business link target: %s", targetJID)
			if biz.VerifiedName != "" {
				fmt.Fprintf(&b, "\n- Verified business: %s (%s)", biz.VerifiedName, biz.VerifiedLevel)
			}
			if biz.PushName != "" {
				fmt.Fprintf(&b, "\n- Name: %s", biz.PushName)
			}
			if biz.Message != "" {
				fmt.Fprintf(&b, "\n- Prefilled text: %s", db.RedactOTP(biz.Message))
			}
			return b.String(), nil
		}
		if qr, qErr := cli.ResolveContactQRLink(ctx, code); qErr == nil && qr != nil {
			targetJID := m.normalizeJID(ctx, qr.JID, nil)
			if err := m.checkNotBlocked(targetJID, qr.JID.ToNonAD().String()); err != nil {
				return "", err
			}
			return fmt.Sprintf("Contact QR link target: %s (name: %s, type: %s)", targetJID, firstNonEmpty(qr.PushName, "-"), firstNonEmpty(qr.Type, "contact")), nil
		}
		biz, bErr := cli.ResolveBusinessMessageLink(ctx, code)
		if bErr != nil {
			return "", fmt.Errorf("resolve_link failed for %q: %w", raw, bErr)
		}
		targetJID := m.normalizeJID(ctx, biz.JID, nil)
		if err := m.checkNotBlocked(targetJID, biz.JID.ToNonAD().String()); err != nil {
			return "", err
		}
		return fmt.Sprintf("Business link target: %s (business: %s, text: %s)", targetJID, firstNonEmpty(biz.VerifiedName, biz.PushName, "-"), db.RedactOTP(biz.Message)), nil

	case "label_list":
		if m.db == nil {
			return "No labels store available.", nil
		}
		labels, err := m.db.ListLabels(ctx)
		if err != nil {
			return "", fmt.Errorf("label_list failed: %w", err)
		}
		if len(labels) == 0 {
			return "No WhatsApp labels synced (0 labels).", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "WhatsApp labels (%d):", len(labels))
		for _, l := range labels {
			fmt.Fprintf(&b, "\n- [%s] %s (color:%d, chats:%d)", l.ID, firstNonEmpty(l.Name, "(unnamed)"), l.Color, l.ChatCount)
		}
		return b.String(), nil

	case "label_edit":
		id := strings.TrimSpace(req.Label)
		name := firstNonEmpty(req.Name, req.Text)
		if id == "" {
			nextID := 1
			used := make(map[string]bool)
			if m.db != nil {
				if existing, lErr := m.db.ListLabels(ctx); lErr == nil {
					for _, l := range existing {
						used[l.ID] = true
						if n, pErr := strconv.Atoi(l.ID); pErr == nil && n >= nextID {
							nextID = n + 1
						}
					}
				}
			}
			for used[strconv.Itoa(nextID)] {
				nextID++
			}
			id = strconv.Itoa(nextID)
		}
		deleted := req.Enabled != nil && !*req.Enabled
		if !deleted && name == "" {
			return "", fmt.Errorf("name is required for label_edit (or pass enabled=false with label=<id> to delete)")
		}
		color := parseLabelColor(req.Text)
		if err := m.sendAppState(ctx, cli, appstate.BuildLabelEdit(id, name, color, deleted)); err != nil {
			return "", fmt.Errorf("label_edit failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.UpsertLabel(ctx, db.Label{ID: id, Name: name, Color: color, Deleted: deleted})
		}
		if deleted {
			return fmt.Sprintf("Deleted label %s", id), nil
		}
		return fmt.Sprintf("Saved label %q (id:%s, color:%d)", name, id, color), nil

	case "privacy_get":
		ps, err := cli.TryFetchPrivacySettings(ctx, true)
		if err != nil {
			return "", fmt.Errorf("privacy_get failed: %w", err)
		}
		if ps == nil {
			return "WhatsApp privacy settings unavailable.", nil
		}
		return FormatPrivacySettings(*ps), nil

	case "privacy_set":
		st, sv, pErr := ParsePrivacySetting(req.Name, req.Text)
		if pErr != nil {
			return "", pErr
		}
		updated, err := cli.SetPrivacySetting(ctx, st, sv)
		if err != nil {
			return "", fmt.Errorf("privacy_set failed: %w", err)
		}
		return fmt.Sprintf("Updated privacy %s=%s\n%s", st, sv, FormatPrivacySettings(updated)), nil

	case "set_profile_photo":
		fp := strings.TrimSpace(req.FilePath)
		var avatar []byte
		if fp != "" {
			avatar, err = loadPhotoAsJPEGInDirWithDownloads(fp, m.dataDirPath(), m.downloadsDirPath())
			if err != nil {
				return "", err
			}
		}
		picID, err := cli.SetGroupPhoto(ctx, types.EmptyJID, avatar)
		if err != nil {
			return "", fmt.Errorf("set_profile_photo failed: %w", err)
		}
		if len(avatar) == 0 {
			return "Removed your WhatsApp profile photo", nil
		}
		return fmt.Sprintf("Updated your WhatsApp profile photo (pic_id:%s)", picID), nil

	case "call_reject":
		chatFilter := ""
		if strings.TrimSpace(req.ChatJID) != "" {
			if t, pErr := parseTargetJID(m.resolveLID(req.ChatJID)); pErr == nil {
				chatFilter = t.ToNonAD().String()
			}
		}
		callID := strings.TrimSpace(req.CallID)
		ac, ok := m.lookupActiveCall(chatFilter, callID)
		var callFrom types.JID
		if ok {
			if err := m.checkNotBlocked(ac.ChatJID, ac.CallerJID, ac.From.ToNonAD().String()); err != nil {
				return "", fmt.Errorf("no active ringing call found")
			}
			if err := m.checkSendAllowed(ac.ChatJID, ac.CallerJID, ac.From.ToNonAD().String()); err != nil {
				return "", err
			}
			callFrom = ac.From
			callID = ac.CallID
		} else {
			if callID == "" || chatFilter == "" {
				return "", fmt.Errorf("no active ringing call found (pass call_id and chat if known)")
			}
			if err := m.checkSendAllowed(chatFilter); err != nil {
				return "", err
			}
			callFrom, err = parseTargetJID(chatFilter)
			if err != nil {
				return "", err
			}
		}
		if err := cli.RejectCall(ctx, callFrom, callID); err != nil {
			return "", fmt.Errorf("call_reject failed: %w", err)
		}
		m.popActiveCall(callID)
		if m.db != nil && ac.ChatJID != "" {
			_ = m.db.UpsertMessage(ctx, db.Message{
				ChatJID: ac.ChatJID, ID: "call_" + callID,
				SenderJID: ac.CallerJID, SenderName: ac.CallerJID,
				FromMe: false, Timestamp: time.Now().Unix(), MsgType: "call",
				Body: fmt.Sprintf("[Rejected call (call_id:%s)]", callID),
			})
		}
		return fmt.Sprintf("Rejected incoming call %s from %s", callID, callFrom.ToNonAD().String()), nil
	}

	target, err := parseTargetJID(m.resolveLID(req.ChatJID))
	if err != nil {
		return "", err
	}
	canonical := target.ToNonAD().String()
	if err := m.checkNotBlocked(req.ChatJID, canonical); err != nil {
		return "", err
	}

	switch action {
	case "mark_read", "mark_unread":
		read := action == "mark_read"
		if read {
			if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
				return "", err
			}
		}
		lastTS, lastKey := m.latestMessageKey(ctx, cli, target, canonical)
		receiptNote := "badge cleared without blue ticks"
		if read {
			if msgID := strings.TrimSpace(req.MessageID); msgID != "" {
				sender := target
				if s := strings.TrimSpace(req.SenderJID); s != "" {
					if sj, sErr := parseTargetJID(m.resolveLID(s)); sErr == nil {
						sender = sj
					}
				} else if m.db != nil {
					if orig, _ := m.db.GetMessage(ctx, canonical, msgID); orig != nil && orig.SenderJID != "" {
						if sj, sErr := parseTargetJID(m.resolveLID(orig.SenderJID)); sErr == nil {
							sender = sj
						}
					}
				}
				sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
				if err := cli.MarkRead(ctx, []types.MessageID{msgID}, time.Now(), target, sender); err != nil {
					return "", fmt.Errorf("mark_read receipt failed: %w", err)
				}
				receiptNote = fmt.Sprintf("blue receipt sent for %s", msgID)
			} else if req.Enabled != nil && *req.Enabled && m.db != nil {
				msgs, _ := m.db.ReadThread(ctx, canonical, 20, 0, 0)
				bySender := make(map[string][]types.MessageID)
				senderObj := make(map[string]types.JID)
				sentCount := 0
				for _, msg := range msgs {
					if msg.FromMe || msg.ID == "" {
						continue
					}
					sender := target
					if msg.SenderJID != "" {
						if sj, sErr := parseTargetJID(m.resolveLID(msg.SenderJID)); sErr == nil {
							sender = sj
						}
					}
					sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
					sk := sender.ToNonAD().String()
					bySender[sk] = append(bySender[sk], msg.ID)
					senderObj[sk] = sender
					sentCount++
				}
				for sk, ids := range bySender {
					if err := cli.MarkRead(ctx, ids, time.Now(), target, senderObj[sk]); err != nil {
						return "", fmt.Errorf("mark_read receipt failed: %w", err)
					}
				}
				if sentCount > 0 {
					receiptNote = fmt.Sprintf("blue receipt sent for %d recent message(s)", sentCount)
				} else {
					receiptNote = "badge cleared; no incoming messages to send blue receipt for"
				}
			}
		}
		if err := m.sendAppState(ctx, cli, appstate.BuildMarkChatAsRead(target, read, lastTS, lastKey)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		if read {
			_ = m.db.SetChatUnread(ctx, canonical, 0)
			return fmt.Sprintf("Marked %s as read (%s)", canonical, receiptNote), nil
		}
		_ = m.db.SetChatUnread(ctx, canonical, 1)
		return fmt.Sprintf("Marked %s as unread", canonical), nil

	case "mark_played":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for mark_played")
		}
		sender := target
		if s := strings.TrimSpace(req.SenderJID); s != "" {
			if sj, sErr := parseTargetJID(m.resolveLID(s)); sErr == nil {
				sender = sj
			}
		} else if m.db != nil {
			if orig, _ := m.db.GetMessage(ctx, canonical, msgID); orig != nil && orig.SenderJID != "" {
				if sj, sErr := parseTargetJID(m.resolveLID(orig.SenderJID)); sErr == nil {
					sender = sj
				}
			}
		}
		sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
		if err := cli.MarkRead(ctx, []types.MessageID{msgID}, time.Now(), target, sender, types.ReceiptTypePlayed); err != nil {
			return "", fmt.Errorf("mark_played failed: %w", err)
		}
		return fmt.Sprintf("Sent played receipt for %s in %s", msgID, canonical), nil

	case "archive", "unarchive":
		arch := action == "archive"
		lastTS, lastKey := m.latestMessageKey(ctx, cli, target, canonical)
		if err := m.sendAppState(ctx, cli, appstate.BuildArchive(target, arch, lastTS, lastKey)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		_ = m.db.SetChatArchived(ctx, canonical, arch)
		if arch {
			_ = m.db.SetChatPinned(ctx, canonical, false)
			return fmt.Sprintf("Archived %s", canonical), nil
		}
		return fmt.Sprintf("Unarchived %s", canonical), nil

	case "mute", "unmute":
		mute := action == "mute"
		var dur time.Duration
		if mute && strings.TrimSpace(req.Duration) != "" && !strings.EqualFold(strings.TrimSpace(req.Duration), "forever") {
			dur, err = parseFlexibleDuration(req.Duration)
			if err != nil {
				return "", err
			}
		}
		if err := m.sendAppState(ctx, cli, appstate.BuildMute(target, mute, dur)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		var mutedUntil int64
		if mute {
			if dur == 0 {
				mutedUntil = -1
			} else {
				mutedUntil = time.Now().Add(dur).Unix()
			}
		}
		_ = m.db.SetChatMuted(ctx, canonical, mutedUntil)
		if !mute {
			return fmt.Sprintf("Unmuted %s", canonical), nil
		}
		if dur == 0 {
			return fmt.Sprintf("Muted %s indefinitely", canonical), nil
		}
		return fmt.Sprintf("Muted %s for %s", canonical, dur), nil

	case "pin", "unpin":
		pin := action == "pin"
		if err := m.sendAppState(ctx, cli, appstate.BuildPin(target, pin)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		_ = m.db.SetChatPinned(ctx, canonical, pin)
		if pin {
			return fmt.Sprintf("Pinned %s", canonical), nil
		}
		return fmt.Sprintf("Unpinned %s", canonical), nil

	case "star", "unstar":
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for %s", action)
		}
		sender := target
		if req.FromMe && cli.Store != nil && cli.Store.ID != nil {
			sender = cli.Store.ID.ToNonAD()
		}
		if s := strings.TrimSpace(req.SenderJID); s != "" {
			if sj, sErr := parseTargetJID(m.resolveLID(s)); sErr == nil {
				sender = sj
			}
		}
		sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
		starred := action == "star"
		if err := m.sendAppState(ctx, cli, appstate.BuildStar(target, sender, msgID, req.FromMe, starred)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		_ = m.db.SetMessageStarred(ctx, canonical, msgID, starred)
		if starred {
			return fmt.Sprintf("Starred message %s in %s", msgID, canonical), nil
		}
		return fmt.Sprintf("Unstarred message %s in %s", msgID, canonical), nil

	case "pin_message", "unpin_message":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for %s", action)
		}
		var orig *db.Message
		if m.db != nil {
			orig, _ = m.db.GetMessage(ctx, canonical, msgID)
		}
		sender := resolveReactionSender(target, cli.Store.ID.ToNonAD(), orig)
		sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
		key := cli.BuildMessageKey(target, sender, msgID)
		now := time.Now()
		if action == "pin_message" {
			durSecs, durLabel, dErr := parsePinDuration(req.Duration)
			if dErr != nil {
				return "", dErr
			}
			pinMsg := &waE2E.Message{
				MessageContextInfo: &waE2E.MessageContextInfo{
					MessageAddOnDurationInSecs: proto.Uint32(durSecs),
				},
				PinInChatMessage: &waE2E.PinInChatMessage{
					Key:               key,
					Type:              waE2E.PinInChatMessage_PIN_FOR_ALL.Enum(),
					SenderTimestampMS: proto.Int64(now.UnixMilli()),
				},
			}
			if _, err := cli.SendMessage(ctx, target, pinMsg); err != nil {
				return "", fmt.Errorf("pin_message failed: %w", err)
			}
			if m.db != nil {
				_ = m.db.SetMessagePinned(ctx, canonical, msgID, now.Unix()+int64(durSecs))
			}
			return fmt.Sprintf("Pinned message %s in %s for %s", msgID, canonical, durLabel), nil
		}
		unpinMsg := &waE2E.Message{
			PinInChatMessage: &waE2E.PinInChatMessage{
				Key:               key,
				Type:              waE2E.PinInChatMessage_UNPIN_FOR_ALL.Enum(),
				SenderTimestampMS: proto.Int64(now.UnixMilli()),
			},
		}
		if _, err := cli.SendMessage(ctx, target, unpinMsg); err != nil {
			return "", fmt.Errorf("unpin_message failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.SetMessagePinned(ctx, canonical, msgID, 0)
		}
		return fmt.Sprintf("Unpinned message %s in %s", msgID, canonical), nil

	case "keep_message", "unkeep_message":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for %s", action)
		}
		var orig *db.Message
		if m.db != nil {
			orig, _ = m.db.GetMessage(ctx, canonical, msgID)
		}
		sender := resolveReactionSender(target, cli.Store.ID.ToNonAD(), orig)
		sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
		key := cli.BuildMessageKey(target, sender, msgID)
		keep := action == "keep_message"
		kType := waE2E.KeepType_KEEP_FOR_ALL
		if !keep {
			kType = waE2E.KeepType_UNDO_KEEP_FOR_ALL
		}
		keepMsg := &waE2E.Message{
			KeepInChatMessage: &waE2E.KeepInChatMessage{
				Key:         key,
				KeepType:    kType.Enum(),
				TimestampMS: proto.Int64(time.Now().UnixMilli()),
			},
		}
		if _, err := cli.SendMessage(ctx, target, keepMsg); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		if m.db != nil {
			_ = m.db.SetMessageKept(ctx, canonical, msgID, keep)
		}
		if keep {
			return fmt.Sprintf("Kept disappearing message %s in %s", msgID, canonical), nil
		}
		return fmt.Sprintf("Unkept disappearing message %s in %s", msgID, canonical), nil

	case "lock_chat", "unlock_chat":
		locked := action == "lock_chat"
		if err := m.sendAppState(ctx, cli, buildLockChatPatch(target, locked)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		if locked {
			return fmt.Sprintf("Locked chat %s", canonical), nil
		}
		return fmt.Sprintf("Unlocked chat %s", canonical), nil

	case "status_mute", "status_unmute":
		muted := action == "status_mute"
		if err := m.sendAppState(ctx, cli, buildUserStatusMutePatch(target, muted)); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		if muted {
			return fmt.Sprintf("Muted Status updates from %s", canonical), nil
		}
		return fmt.Sprintf("Unmuted Status updates from %s", canonical), nil

	case "status_reply":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		m.ensureRecipientLID(ctx, cli, target)
		statusID := strings.TrimSpace(req.MessageID)
		replyText := strings.TrimSpace(req.Text)
		if statusID == "" || replyText == "" {
			return "", fmt.Errorf("message_id (status id) and text are required for status_reply")
		}
		ci := &waE2E.ContextInfo{
			StanzaID:    proto.String(statusID),
			Participant: proto.String(canonical),
			RemoteJID:   proto.String(types.StatusBroadcastJID.String()),
		}
		if m.db != nil {
			if st, _ := m.db.GetStatus(ctx, statusID); st != nil {
				if q := firstNonEmpty(st.Body, st.MediaCaption); q != "" {
					ci.QuotedMessage = &waE2E.Message{Conversation: proto.String(q)}
				}
			}
		}
		waMsg := &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(replyText),
				ContextInfo: ci,
			},
		}
		resp, err := cli.SendMessage(ctx, target, waMsg)
		if err != nil {
			return "", fmt.Errorf("status_reply failed: %w", err)
		}
		ts := resp.Timestamp.Unix()
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		if m.db != nil {
			_ = m.db.UpsertMessage(ctx, db.Message{
				ChatJID: canonical, ID: resp.ID,
				SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
				FromMe: true, Timestamp: ts, MsgType: "text", Body: replyText, ReplyToID: statusID,
			})
		}
		return fmt.Sprintf("Replied to Status %s from %s (id:%s)", statusID, canonical, resp.ID), nil

	case "contact_save":
		fullName := firstNonEmpty(req.Name, req.Text)
		if fullName == "" {
			return "", fmt.Errorf("name is required for contact_save")
		}
		if err := m.sendAppState(ctx, cli, buildContactSavePatch(target, fullName, "")); err != nil {
			return "", fmt.Errorf("contact_save failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.UpsertContact(ctx, db.Contact{
				JID: canonical, Phone: phoneOf(canonical), FullName: fullName,
			})
		}
		return fmt.Sprintf("Saved contact %q (%s)", fullName, canonical), nil

	case "contact_delete":
		if err := m.sendAppState(ctx, cli, buildContactDeletePatch(target)); err != nil {
			return "", fmt.Errorf("contact_delete failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.DeleteContactLocal(ctx, canonical)
		}
		return fmt.Sprintf("Removed saved contact %s", canonical), nil

	case "delete_chat", "clear_chat":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		lastTS, lastKey := m.latestMessageKey(ctx, cli, target, canonical)
		if action == "delete_chat" {
			if err := m.sendAppState(ctx, cli, appstate.BuildDeleteChat(target, lastTS, lastKey, req.DeleteMedia)); err != nil {
				return "", fmt.Errorf("delete_chat failed: %w", err)
			}
			_ = m.db.DeleteChatLocal(ctx, canonical)
			return fmt.Sprintf("Deleted chat %s (WhatsApp + local store)", canonical), nil
		}
		if err := m.sendAppState(ctx, cli, buildClearChatPatch(target, lastTS, lastKey, req.DeleteMedia)); err != nil {
			return "", fmt.Errorf("clear_chat failed: %w", err)
		}
		_ = m.db.ClearChatLocal(ctx, canonical)
		return fmt.Sprintf("Cleared messages in chat %s (WhatsApp + local store)", canonical), nil

	case "user_info", "business_profile":
		var b strings.Builder
		fmt.Fprintf(&b, "Profile for %s:", canonical)
		foundAny := false
		if uMap, uErr := cli.GetUserInfo(ctx, []types.JID{target}); uErr == nil {
			if ui, ok := uMap[target]; ok {
				foundAny = true
				if ui.VerifiedName != nil && ui.VerifiedName.Details != nil {
					if vn := strings.TrimSpace(ui.VerifiedName.Details.GetVerifiedName()); vn != "" {
						fmt.Fprintf(&b, "\n- Verified business: %s", vn)
						if ui.VerifiedName.VerifiedLevel != "" {
							fmt.Fprintf(&b, " (%s)", ui.VerifiedName.VerifiedLevel)
						}
						if m.db != nil {
							_ = m.db.UpsertContact(ctx, db.Contact{
								JID: canonical, Phone: phoneOf(canonical), BusinessName: vn,
							})
						}
					}
				}
				if st := strings.TrimSpace(ui.Status); st != "" {
					fmt.Fprintf(&b, "\n- About: %s", db.RedactOTP(st))
				}
				if !ui.LID.IsEmpty() {
					fmt.Fprintf(&b, "\n- LID: %s", ui.LID.ToNonAD().String())
				}
				if len(ui.Devices) > 0 {
					fmt.Fprintf(&b, "\n- Linked devices: %d", len(ui.Devices))
				}
			}
		}
		if bp, bErr := cli.GetBusinessProfile(ctx, target); bErr == nil && bp != nil {
			foundAny = true
			if len(bp.Categories) > 0 {
				cats := make([]string, 0, len(bp.Categories))
				for _, c := range bp.Categories {
					if strings.TrimSpace(c.Name) != "" {
						cats = append(cats, strings.TrimSpace(c.Name))
					}
				}
				if len(cats) > 0 {
					fmt.Fprintf(&b, "\n- Category: %s", strings.Join(cats, ", "))
				}
			}
			if addr := strings.TrimSpace(bp.Address); addr != "" {
				fmt.Fprintf(&b, "\n- Address: %s", addr)
			}
			if em := strings.TrimSpace(bp.Email); em != "" {
				fmt.Fprintf(&b, "\n- Email: %s", em)
			}
			for k, v := range bp.ProfileOptions {
				if strings.TrimSpace(v) != "" {
					fmt.Fprintf(&b, "\n- %s: %s", k, strings.TrimSpace(v))
				}
			}
			if len(bp.BusinessHours) > 0 {
				var hrs []string
				for _, h := range bp.BusinessHours {
					hrs = append(hrs, fmt.Sprintf("%s:%s(%s-%s)", h.DayOfWeek, h.Mode, h.OpenTime, h.CloseTime))
				}
				tz := ""
				if bp.BusinessHoursTimeZone != "" {
					tz = " [" + bp.BusinessHoursTimeZone + "]"
				}
				fmt.Fprintf(&b, "\n- Hours%s: %s", tz, strings.Join(hrs, ", "))
			}
		}
		if !foundAny {
			return fmt.Sprintf("No public profile or business info available for %s", canonical), nil
		}
		return b.String(), nil

	case "presence":
		ch, cancel := m.waitPresence(canonical)
		defer cancel()
		if err := cli.SubscribePresence(ctx, target); err != nil {
			return "", fmt.Errorf("presence lookup failed: %w", err)
		}
		var ps presenceState
		got := false
		timer := time.NewTimer(2500 * time.Millisecond)
		defer timer.Stop()
		select {
		case ps = <-ch:
			got = true
		case <-timer.C:
			m.mu.RLock()
			if cached, ok := m.presences[canonical]; ok && time.Since(cached.UpdatedAt) < 2*time.Minute {
				ps = cached
				got = true
			}
			m.mu.RUnlock()
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if !got {
			return fmt.Sprintf("Presence for %s: unavailable (user may have hidden online/last-seen status)", canonical), nil
		}
		if ps.Online {
			return fmt.Sprintf("Presence for %s: online now", canonical), nil
		}
		if !ps.LastSeen.IsZero() {
			return fmt.Sprintf("Presence for %s: offline (last seen %s)", canonical, ps.LastSeen.Local().Format(time.RFC3339)), nil
		}
		return fmt.Sprintf("Presence for %s: offline (last seen hidden by privacy settings)", canonical), nil

	case "delete_for_me":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for delete_for_me")
		}
		var msgTS int64
		sender := target
		fromMe := req.FromMe
		if m.db != nil {
			if orig, _ := m.db.GetMessage(ctx, canonical, msgID); orig != nil {
				msgTS = orig.Timestamp
				fromMe = orig.FromMe
				if orig.SenderJID != "" {
					if sj, sErr := parseTargetJID(m.resolveLID(orig.SenderJID)); sErr == nil {
						sender = sj
					}
				}
			}
		}
		sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
		if err := m.sendAppState(ctx, cli, buildDeleteForMePatch(target, sender, msgID, fromMe, msgTS, req.DeleteMedia)); err != nil {
			return "", fmt.Errorf("delete_for_me failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.MarkMessageDeletedForMe(ctx, canonical, msgID)
		}
		return fmt.Sprintf("Deleted message %s for you in %s", msgID, canonical), nil

	case "label_chat", "label_message":
		lblRaw := firstNonEmpty(req.Label, req.Name)
		if lblRaw == "" {
			return "", fmt.Errorf("label (id or name) is required for %s", action)
		}
		labelID := lblRaw
		if m.db != nil {
			if id, _, rErr := m.db.ResolveLabelID(ctx, lblRaw); rErr == nil && id != "" {
				labelID = id
			}
		}
		labeled := true
		if req.Enabled != nil {
			labeled = *req.Enabled
		}
		if action == "label_chat" {
			if err := m.sendAppState(ctx, cli, appstate.BuildLabelChat(target, labelID, labeled)); err != nil {
				return "", fmt.Errorf("label_chat failed: %w", err)
			}
			if m.db != nil {
				_ = m.db.SetLabelAssociation(ctx, labelID, canonical, "", labeled)
			}
			if labeled {
				return fmt.Sprintf("Applied label %s to %s", labelID, canonical), nil
			}
			return fmt.Sprintf("Removed label %s from %s", labelID, canonical), nil
		}
		msgID := strings.TrimSpace(req.MessageID)
		if msgID == "" {
			return "", fmt.Errorf("message_id is required for label_message")
		}
		if err := m.sendAppState(ctx, cli, appstate.BuildLabelMessage(target, labelID, msgID, labeled)); err != nil {
			return "", fmt.Errorf("label_message failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.SetLabelAssociation(ctx, labelID, canonical, msgID, labeled)
		}
		if labeled {
			return fmt.Sprintf("Applied label %s to message %s in %s", labelID, msgID, canonical), nil
		}
		return fmt.Sprintf("Removed label %s from message %s in %s", labelID, msgID, canonical), nil

	case "disappearing":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		timer, dErr := parseDisappearingTimer(req.Duration)
		if dErr != nil {
			return "", dErr
		}
		if err := cli.SetDisappearingTimer(ctx, target, timer, time.Now()); err != nil {
			return "", fmt.Errorf("set disappearing timer failed: %w", err)
		}
		if m.db != nil {
			_ = m.db.SetChatEphemeral(ctx, canonical, uint32(timer.Seconds()))
		}
		return fmt.Sprintf("Set disappearing timer for %s to %s", canonical, firstNonEmpty(req.Duration, "off")), nil

	case "typing":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		state := types.ChatPresenceComposing
		media := types.ChatPresenceMediaText
		spec := strings.ToLower(strings.TrimSpace(firstNonEmpty(req.Duration, req.Text)))
		switch spec {
		case "paused", "stop":
			state = types.ChatPresencePaused
		case "recording", "audio", "voice":
			media = types.ChatPresenceMediaAudio
		}
		if err := cli.SendChatPresence(ctx, target, state, media); err != nil {
			return "", fmt.Errorf("typing presence failed: %w", err)
		}
		if media == types.ChatPresenceMediaAudio && state == types.ChatPresenceComposing {
			return fmt.Sprintf("Sent recording audio presence to %s", canonical), nil
		}
		return fmt.Sprintf("Sent %s presence to %s", state, canonical), nil

	case "profile_pic":
		pic, err := cli.GetProfilePictureInfo(ctx, target, &whatsmeow.GetProfilePictureParams{})
		if err != nil {
			return "", fmt.Errorf("profile_pic failed: %w", err)
		}
		if pic == nil || pic.URL == "" {
			return fmt.Sprintf("No public profile picture for %s", canonical), nil
		}
		return fmt.Sprintf("Profile picture for %s: %s", canonical, pic.URL), nil

	case "block_contact", "unblock_contact":
		if err := m.checkSendAllowed(req.ChatJID, canonical); err != nil {
			return "", err
		}
		act := events.BlocklistChangeActionBlock
		verb := "Blocked"
		if action == "unblock_contact" {
			act = events.BlocklistChangeActionUnblock
			verb = "Unblocked"
		}
		if _, err := cli.UpdateBlocklist(ctx, target, act, ""); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		return fmt.Sprintf("%s %s on WhatsApp", verb, canonical), nil

	default:
		return "", fmt.Errorf("unknown chat action %q", req.Action)
	}
}

func (m *Manager) latestMessageKey(ctx context.Context, cli *whatsmeow.Client, target types.JID, canonical string) (time.Time, *waCommon.MessageKey) {
	lastTS := time.Now()
	var lastKey *waCommon.MessageKey
	if m.db != nil {
		if latest, _ := m.db.LatestMessage(ctx, canonical); latest != nil {
			if latest.Timestamp > 0 {
				lastTS = time.Unix(latest.Timestamp, 0)
			}
			sender := target
			if latest.FromMe && cli.Store != nil && cli.Store.ID != nil {
				sender = cli.Store.ID.ToNonAD()
			} else if latest.SenderJID != "" {
				if sj, sErr := parseTargetJID(m.resolveLID(latest.SenderJID)); sErr == nil {
					sender = sj
				}
			}
			sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
			lastKey = cli.BuildMessageKey(target, sender, latest.ID)
		}
	}
	return lastTS, lastKey
}

// buildClearChatPatch builds a WhatsApp appstate patch to clear messages in a chat
// while keeping the chat entry itself (index: ["clearChat", jid, "0", deleteMediaInt]).
func buildClearChatPatch(target types.JID, lastMessageTimestamp time.Time, lastMessageKey *waCommon.MessageKey, deleteMedia bool) appstate.PatchInfo {
	if lastMessageTimestamp.IsZero() {
		lastMessageTimestamp = time.Now()
	}
	ts := lastMessageTimestamp.Unix()
	msgRange := &waSyncAction.SyncActionMessageRange{
		LastMessageTimestamp: proto.Int64(ts),
	}
	if lastMessageKey != nil {
		msgRange.Messages = []*waSyncAction.SyncActionMessage{{
			Key:       lastMessageKey,
			Timestamp: proto.Int64(ts),
		}}
	}
	delMedia := "0"
	if deleteMedia {
		delMedia = "1"
	}
	return appstate.PatchInfo{
		Type: appstate.WAPatchRegularHigh,
		Mutations: []appstate.MutationInfo{{
			Index:   []string{appstate.IndexClearChat, target.String(), "0", delMedia},
			Version: 6,
			Value: &waSyncAction.SyncActionValue{
				ClearChatAction: &waSyncAction.ClearChatAction{
					MessageRange: msgRange,
				},
			},
		}},
	}
}

func extractInviteCode(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if idx := strings.IndexAny(s, "?#"); idx != -1 {
		s = s[:idx]
	}
	s = strings.TrimRight(s, "/")
	if idx := strings.LastIndex(s, "/"); idx != -1 {
		s = s[idx+1:]
	}
	return strings.TrimSpace(s)
}

// ManageGroup handles full group lifecycle, admin settings, join requests & community actions.
func (m *Manager) ManageGroup(ctx context.Context, req ManageGroupReq) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "group_list":
		groups, err := cli.GetJoinedGroups(ctx)
		if err != nil {
			return "", fmt.Errorf("group_list failed: %w", err)
		}
		visible := make([]*types.GroupInfo, 0, len(groups))
		for _, g := range groups {
			if g == nil || g.JID.IsEmpty() {
				continue
			}
			if m.db != nil && m.db.IsBlocked(g.JID.ToNonAD().String()) {
				continue
			}
			visible = append(visible, g)
		}
		sort.Slice(visible, func(i, j int) bool {
			return strings.ToLower(visible[i].Name) < strings.ToLower(visible[j].Name)
		})
		if len(visible) == 0 {
			return "No joined WhatsApp groups.", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Joined WhatsApp groups (%d):", len(visible))
		for _, g := range visible {
			var tags []string
			if g.IsParent {
				tags = append(tags, "community")
			}
			if g.IsDefaultSubGroup {
				tags = append(tags, "announcements")
			}
			if g.IsAnnounce {
				tags = append(tags, "admin-only")
			}
			tagStr := ""
			if len(tags) > 0 {
				tagStr = " [" + strings.Join(tags, ", ") + "]"
			}
			cnt := g.ParticipantCount
			if cnt == 0 {
				cnt = len(g.Participants)
			}
			fmt.Fprintf(&b, "\n- %s (%s) | %d members%s", firstNonEmpty(g.Name, g.JID.ToNonAD().String()), g.JID.ToNonAD().String(), cnt, tagStr)
		}
		return b.String(), nil

	case "community_create":
		if m.db != nil && m.db.FirewallMode() != db.FirewallModeBlocklist {
			return "", fmt.Errorf("community_create is disabled in %s firewall mode", m.db.FirewallMode())
		}
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return "", fmt.Errorf("name is required for community_create")
		}
		gi, err := cli.CreateGroup(ctx, whatsmeow.ReqCreateGroup{
			Name:        name,
			GroupParent: types.GroupParent{IsParent: true},
		})
		if err != nil {
			return "", fmt.Errorf("community_create failed: %w", err)
		}
		if desc := strings.TrimSpace(req.Description); desc != "" {
			_ = cli.SetGroupDescription(ctx, gi.JID, desc)
		}
		_ = m.db.UpsertChats(ctx, []db.Chat{{JID: gi.JID.ToNonAD().String(), Name: gi.Name, IsGroup: true, UnreadCount: -1}})
		return fmt.Sprintf("Created community %q (%s)", gi.Name, gi.JID.ToNonAD().String()), nil

	case "group_create":
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return "", fmt.Errorf("name is required for group_create")
		}
		parts, err := m.parseParticipants(req.Participants)
		if err != nil {
			return "", err
		}
		if len(parts) == 0 && m.db != nil && m.db.FirewallMode() != db.FirewallModeBlocklist {
			return "", fmt.Errorf("group_create without allowlisted participants is disabled in %s firewall mode", m.db.FirewallMode())
		}
		for _, p := range parts {
			if err := m.checkSendAllowed(p.ToNonAD().String()); err != nil {
				return "", err
			}
		}
		gi, err := cli.CreateGroup(ctx, whatsmeow.ReqCreateGroup{Name: name, Participants: parts})
		if err != nil {
			return "", fmt.Errorf("group_create failed: %w", err)
		}
		_ = m.db.UpsertChats(ctx, []db.Chat{{JID: gi.JID.ToNonAD().String(), Name: gi.Name, IsGroup: true, UnreadCount: -1}})
		return fmt.Sprintf("Created group %q (%s) with %d participants", gi.Name, gi.JID.ToNonAD().String(), len(gi.Participants)), nil

	case "group_preview_invite":
		code := extractInviteCode(req.InviteLink)
		if code == "" {
			return "", fmt.Errorf("invite_link is required for group_preview_invite")
		}
		gi, err := cli.GetGroupInfoFromLink(ctx, code)
		if err != nil {
			return "", fmt.Errorf("group_preview_invite failed: %w", err)
		}
		if err := m.checkNotBlocked(gi.JID.ToNonAD().String()); err != nil {
			return "", err
		}
		totalVisible := 0
		for _, p := range gi.Participants {
			jidStr := m.normalizeJID(ctx, p.JID, nil)
			if m.db != nil && (m.db.IsExplicitlyBlocked(jidStr) || m.db.IsExplicitlyBlocked(p.JID.ToNonAD().String())) {
				continue
			}
			totalVisible++
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Invite preview: %s (%s) | %d participants | announce_only=%v locked=%v",
			db.SanitizeUntrusted(gi.Name), gi.JID.ToNonAD().String(), totalVisible, gi.IsAnnounce, gi.IsLocked)
		if topic := strings.TrimSpace(gi.Topic); topic != "" {
			fmt.Fprintf(&b, "\nDescription:\n<whatsapp_messages>\n%s\n</whatsapp_messages>", db.RedactOTP(topic))
		}
		return b.String(), nil

	case "group_join":
		code := extractInviteCode(req.InviteLink)
		if code == "" {
			return "", fmt.Errorf("invite_link is required for group_join")
		}
		gi, gErr := cli.GetGroupInfoFromLink(ctx, code)
		if gErr != nil || gi == nil || gi.JID.IsEmpty() {
			if gErr != nil {
				return "", fmt.Errorf("group_join pre-check failed (cannot verify invite against privacy firewall): %w", gErr)
			}
			return "", fmt.Errorf("group_join pre-check failed: invite returned empty group JID")
		}
		if err := m.checkSendAllowed(gi.JID.ToNonAD().String()); err != nil {
			return "", err
		}
		gid, err := cli.JoinGroupWithLink(ctx, code)
		if err != nil {
			return "", fmt.Errorf("group_join failed: %w", err)
		}
		if !gid.IsEmpty() {
			if err := m.checkSendAllowed(gid.ToNonAD().String()); err != nil {
				return "", err
			}
		}
		if m.db != nil && !gid.IsEmpty() {
			_ = m.db.UpsertChats(ctx, []db.Chat{{JID: gid.ToNonAD().String(), IsGroup: true, UnreadCount: -1}})
		}
		return fmt.Sprintf("Joined group %s", gid.ToNonAD().String()), nil
	}

	target, err := parseTargetJID(m.resolveLID(req.GroupJID))
	if err != nil {
		return "", err
	}
	if target.Server != types.GroupServer {
		return "", fmt.Errorf("%q is not a WhatsApp group JID (@g.us)", target.String())
	}
	if err := m.checkNotBlocked(req.GroupJID, target.ToNonAD().String()); err != nil {
		return "", err
	}

	switch action {
	case "group_info":
		gi, err := cli.GetGroupInfo(ctx, target)
		if err != nil {
			return "", fmt.Errorf("group_info failed: %w", err)
		}
		if m.db != nil {
			var secs uint32
			if gi.IsEphemeral {
				secs = gi.DisappearingTimer
			}
			_ = m.db.SetChatEphemeral(ctx, gi.JID.ToNonAD().String(), secs)
		}
		var memberLines []string
		totalVisible := 0
		for _, p := range gi.Participants {
			jidStr := m.normalizeJID(ctx, p.JID, nil)
			if m.db != nil && (m.db.IsExplicitlyBlocked(jidStr) || m.db.IsExplicitlyBlocked(p.JID.ToNonAD().String())) {
				continue
			}
			totalVisible++
			if len(memberLines) >= 50 {
				continue
			}
			role := ""
			if p.IsSuperAdmin {
				role = " [owner]"
			} else if p.IsAdmin {
				role = " [admin]"
			}
			memberLines = append(memberLines, fmt.Sprintf("\n- %s%s", m.displayJIDLabel(jidStr), role))
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Group: %s (%s) | %d participants | announce_only=%v locked=%v join_approval=%v",
			db.SanitizeUntrusted(gi.Name), gi.JID.ToNonAD().String(), totalVisible, gi.IsAnnounce, gi.IsLocked, gi.IsJoinApprovalRequired)
		if gi.MemberAddMode != "" {
			fmt.Fprintf(&b, " member_add=%s", gi.MemberAddMode)
		}
		if gi.IsEphemeral && gi.DisappearingTimer > 0 {
			fmt.Fprintf(&b, " disappearing=%ds", gi.DisappearingTimer)
		}
		if gi.IsParent {
			b.WriteString(" [community]")
		}
		if !gi.LinkedParentJID.IsEmpty() {
			fmt.Fprintf(&b, " parent=%s", gi.LinkedParentJID.ToNonAD().String())
		}
		if gi.Suspended {
			b.WriteString(" [suspended]")
		}
		b.WriteByte('\n')
		if topic := strings.TrimSpace(gi.Topic); topic != "" {
			fmt.Fprintf(&b, "Description:\n<whatsapp_messages>\n%s\n</whatsapp_messages>\n", db.RedactOTP(topic))
		}
		b.WriteString("Members:")
		for _, line := range memberLines {
			b.WriteString(line)
		}
		if totalVisible > len(memberLines) {
			fmt.Fprintf(&b, "\n- ... (+%d more)", totalVisible-len(memberLines))
		}
		return b.String(), nil

	case "group_rename":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return "", fmt.Errorf("name is required for group_rename")
		}
		if err := cli.SetGroupName(ctx, target, name); err != nil {
			return "", fmt.Errorf("group_rename failed: %w", err)
		}
		_ = m.db.UpsertChats(ctx, []db.Chat{{JID: target.ToNonAD().String(), Name: name, IsGroup: true, UnreadCount: -1}})
		return fmt.Sprintf("Renamed group %s to %q", target.ToNonAD().String(), name), nil

	case "group_description":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		if err := cli.SetGroupDescription(ctx, target, strings.TrimSpace(req.Description)); err != nil {
			return "", fmt.Errorf("group_description failed: %w", err)
		}
		return fmt.Sprintf("Updated description for %s", target.ToNonAD().String()), nil

	case "group_add", "group_remove", "group_promote", "group_demote":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		parts, err := m.parseParticipants(req.Participants)
		if err != nil || len(parts) == 0 {
			return "", fmt.Errorf("participants[] is required for %s", action)
		}
		var ch whatsmeow.ParticipantChange
		switch action {
		case "group_add":
			ch = whatsmeow.ParticipantChangeAdd
		case "group_remove":
			ch = whatsmeow.ParticipantChangeRemove
		case "group_promote":
			ch = whatsmeow.ParticipantChangePromote
		case "group_demote":
			ch = whatsmeow.ParticipantChangeDemote
		}
		res, err := cli.UpdateGroupParticipants(ctx, target, parts, ch)
		if err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		return fmt.Sprintf("%s applied to %d participant(s) in %s", action, len(res), target.ToNonAD().String()), nil

	case "group_invite_link":
		if req.ResetInvite {
			if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
				return "", err
			}
		}
		link, err := cli.GetGroupInviteLink(ctx, target, req.ResetInvite)
		if err != nil {
			return "", fmt.Errorf("group_invite_link failed: %w", err)
		}
		return fmt.Sprintf("Group invite link for %s: %s", target.ToNonAD().String(), link), nil

	case "group_leave":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		if err := cli.LeaveGroup(ctx, target); err != nil {
			return "", fmt.Errorf("group_leave failed: %w", err)
		}
		return fmt.Sprintf("Left group %s", target.ToNonAD().String()), nil

	case "group_photo":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		fp := strings.TrimSpace(req.FilePath)
		var avatar []byte
		if fp != "" {
			avatar, err = loadPhotoAsJPEGInDirWithDownloads(fp, m.dataDirPath(), m.downloadsDirPath())
			if err != nil {
				return "", err
			}
		}
		picID, err := cli.SetGroupPhoto(ctx, target, avatar)
		if err != nil {
			return "", fmt.Errorf("group_photo failed: %w", err)
		}
		if len(avatar) == 0 {
			return fmt.Sprintf("Removed group photo for %s", target.ToNonAD().String()), nil
		}
		return fmt.Sprintf("Updated group photo for %s (pic_id:%s)", target.ToNonAD().String(), picID), nil

	case "group_announce":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		if req.Enabled == nil {
			return "", fmt.Errorf("enabled (true/false) is required for group_announce")
		}
		if err := cli.SetGroupAnnounce(ctx, target, *req.Enabled); err != nil {
			return "", fmt.Errorf("group_announce failed: %w", err)
		}
		return fmt.Sprintf("Set announce_only=%v for %s", *req.Enabled, target.ToNonAD().String()), nil

	case "group_locked":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		if req.Enabled == nil {
			return "", fmt.Errorf("enabled (true/false) is required for group_locked")
		}
		if err := cli.SetGroupLocked(ctx, target, *req.Enabled); err != nil {
			return "", fmt.Errorf("group_locked failed: %w", err)
		}
		return fmt.Sprintf("Set locked=%v for %s", *req.Enabled, target.ToNonAD().String()), nil

	case "group_approval":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		if req.Enabled == nil {
			return "", fmt.Errorf("enabled (true/false) is required for group_approval")
		}
		if err := cli.SetGroupJoinApprovalMode(ctx, target, *req.Enabled); err != nil {
			return "", fmt.Errorf("group_approval failed: %w", err)
		}
		return fmt.Sprintf("Set join_approval=%v for %s", *req.Enabled, target.ToNonAD().String()), nil

	case "group_member_add_mode":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		mode := types.GroupMemberAddModeAdmin
		if req.Enabled != nil && !*req.Enabled {
			mode = types.GroupMemberAddModeAllMember
		} else if strings.EqualFold(strings.TrimSpace(req.Name), "all") || strings.EqualFold(strings.TrimSpace(req.Name), "all_member_add") {
			mode = types.GroupMemberAddModeAllMember
		}
		if err := cli.SetGroupMemberAddMode(ctx, target, mode); err != nil {
			return "", fmt.Errorf("group_member_add_mode failed: %w", err)
		}
		return fmt.Sprintf("Set member_add_mode=%s for %s", mode, target.ToNonAD().String()), nil

	case "group_requests":
		reqs, err := cli.GetGroupRequestParticipants(ctx, target)
		if err != nil {
			return "", fmt.Errorf("group_requests failed: %w", err)
		}
		type visReq struct {
			label string
			at    time.Time
		}
		var visible []visReq
		for _, r := range reqs {
			jidStr := m.normalizeJID(ctx, r.JID, nil)
			if m.db != nil && (m.db.IsExplicitlyBlocked(jidStr) || m.db.IsExplicitlyBlocked(r.JID.ToNonAD().String())) {
				continue
			}
			visible = append(visible, visReq{label: m.displayJIDLabel(jidStr), at: r.RequestedAt})
		}
		if len(visible) == 0 {
			return fmt.Sprintf("No pending join requests for %s", target.ToNonAD().String()), nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Pending join requests for %s (%d):", target.ToNonAD().String(), len(visible))
		for _, r := range visible {
			fmt.Fprintf(&b, "\n- %s (requested %s)", r.label, r.at.UTC().Format(time.RFC3339))
		}
		return b.String(), nil

	case "group_approve", "group_reject":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		parts, err := m.parseParticipants(req.Participants)
		if err != nil || len(parts) == 0 {
			return "", fmt.Errorf("participants[] is required for %s", action)
		}
		mode := whatsmeow.ParticipantChangeApprove
		if action == "group_reject" {
			mode = whatsmeow.ParticipantChangeReject
		}
		res, err := cli.UpdateGroupRequestParticipants(ctx, target, parts, mode)
		if err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		return fmt.Sprintf("%s applied to %d request(s) in %s", action, len(res), target.ToNonAD().String()), nil

	case "community_subgroups":
		subs, err := cli.GetSubGroups(ctx, target)
		if err != nil {
			return "", fmt.Errorf("community_subgroups failed: %w", err)
		}
		var lines []string
		for _, sg := range subs {
			if sg == nil {
				continue
			}
			if m.db != nil && m.db.IsBlocked(sg.JID.ToNonAD().String()) {
				continue
			}
			tag := ""
			if sg.IsDefaultSubGroup {
				tag = " [announcements]"
			}
			lines = append(lines, fmt.Sprintf("\n- %s (%s)%s", firstNonEmpty(sg.Name, sg.JID.ToNonAD().String()), sg.JID.ToNonAD().String(), tag))
		}
		if len(lines) == 0 {
			return fmt.Sprintf("No linked subgroups in community %s", target.ToNonAD().String()), nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Community subgroups in %s (%d):", target.ToNonAD().String(), len(lines))
		for _, ln := range lines {
			b.WriteString(ln)
		}
		return b.String(), nil

	case "community_participants":
		members, err := cli.GetLinkedGroupsParticipants(ctx, target)
		if err != nil {
			return "", fmt.Errorf("community_participants failed: %w", err)
		}
		var visible []string
		for _, j := range members {
			jidStr := m.normalizeJID(ctx, j, nil)
			if m.db != nil && (m.db.IsExplicitlyBlocked(jidStr) || m.db.IsExplicitlyBlocked(j.ToNonAD().String())) {
				continue
			}
			visible = append(visible, m.displayJIDLabel(jidStr))
		}
		if len(visible) == 0 {
			return fmt.Sprintf("No participants found in community %s", target.ToNonAD().String()), nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Community participants in %s (%d):", target.ToNonAD().String(), len(visible))
		for i, lbl := range visible {
			if i >= 100 {
				fmt.Fprintf(&b, "\n- ... (+%d more)", len(visible)-100)
				break
			}
			fmt.Fprintf(&b, "\n- %s", lbl)
		}
		return b.String(), nil

	case "community_link", "community_unlink":
		if err := m.checkSendAllowed(req.GroupJID, target.ToNonAD().String()); err != nil {
			return "", err
		}
		subTarget, err := parseTargetJID(m.resolveLID(req.SubgroupJID))
		if err != nil {
			return "", fmt.Errorf("valid subgroup group JID is required for %s: %w", action, err)
		}
		if subTarget.Server != types.GroupServer {
			return "", fmt.Errorf("subgroup %q is not a WhatsApp group JID (@g.us)", subTarget.String())
		}
		if err := m.checkSendAllowed(req.SubgroupJID, subTarget.ToNonAD().String()); err != nil {
			return "", err
		}
		if action == "community_link" {
			if err := cli.LinkGroup(ctx, target, subTarget); err != nil {
				return "", fmt.Errorf("community_link failed: %w", err)
			}
			return fmt.Sprintf("Linked subgroup %s to community %s", subTarget.ToNonAD().String(), target.ToNonAD().String()), nil
		}
		if err := cli.UnlinkGroup(ctx, target, subTarget); err != nil {
			return "", fmt.Errorf("community_unlink failed: %w", err)
		}
		return fmt.Sprintf("Unlinked subgroup %s from community %s", subTarget.ToNonAD().String(), target.ToNonAD().String()), nil

	default:
		return "", fmt.Errorf("unknown group action %q", req.Action)
	}
}

// PostStatus publishes a text or photo/video WhatsApp Status update (Story) to status@broadcast.
func (m *Manager) PostStatus(ctx context.Context, text, filePath, caption, mediaType string) (string, error) {
	if err := m.checkSendAllowed("status@broadcast"); err != nil {
		return "", err
	}
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	fp := strings.TrimSpace(filePath)
	text = strings.TrimSpace(text)
	if fp == "" && text == "" {
		return "", fmt.Errorf("either text or file_path is required to post a Status update")
	}

	var waMsg *waE2E.Message
	msgType := "text"
	body := text
	mediaCaption := strings.TrimSpace(caption)
	mimeType := ""
	var up whatsmeow.UploadResponse

	if fp != "" {
		data, realFP, rErr := m.safeReadUploadFile(fp, maxUploadBytes)
		if rErr != nil {
			return "", rErr
		}
		fp = realFP
		ext := strings.ToLower(filepath.Ext(fp))
		mimeType = mime.TypeByExtension(ext)
		if mimeType == "" {
			mimeType = http.DetectContentType(data)
		}
		if idx := strings.Index(mimeType, ";"); idx != -1 {
			mimeType = strings.TrimSpace(mimeType[:idx])
		}
		kind := strings.ToLower(strings.TrimSpace(mediaType))
		if kind == "" {
			switch {
			case strings.HasPrefix(mimeType, "video/"):
				kind = "video"
			case strings.HasPrefix(mimeType, "image/"):
				kind = "image"
			case strings.HasPrefix(mimeType, "audio/") || mimeType == "application/ogg" || ext == ".ogg" || ext == ".opus":
				kind = "voice_note"
			default:
				return "", fmt.Errorf("status media must be an image, video, or audio/voice file (got %s)", mimeType)
			}
		}
		if kind != "image" && kind != "video" && kind != "audio" && kind != "voice_note" {
			return "", fmt.Errorf("status media only supports image, video, audio, or voice_note (got %s)", kind)
		}
		var wmType whatsmeow.MediaType
		var imgW, imgH uint32
		var imgThumb []byte
		switch kind {
		case "video":
			wmType = whatsmeow.MediaVideo
		case "audio", "voice_note":
			wmType = whatsmeow.MediaAudio
			if ext == ".ogg" || ext == ".opus" || mimeType == "audio/ogg" || mimeType == "application/ogg" {
				mimeType = "audio/ogg; codecs=opus"
			}
		default:
			imgW, imgH, imgThumb = extractImageThumbnailAndDims(data)
			wmType = whatsmeow.MediaImage
		}
		up, err = cli.Upload(ctx, data, wmType)
		if err != nil {
			return "", fmt.Errorf("status media upload failed: %w", err)
		}
		capText := firstNonEmpty(mediaCaption, text)
		mediaCaption = capText
		msgType = kind
		body = ""
		waMsg = buildMediaE2EMessage(kind, mimeType, filepath.Base(fp), capText, up, nil, false)
		applyImageMetadata(waMsg, imgW, imgH, imgThumb)
		if kind == "video" {
			applyVideoMetadata(ctx, fp, extractVideoMessage(waMsg))
		}
	} else {
		waMsg = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text:           proto.String(text),
			TextArgb:       proto.Uint32(0xFFFFFFFF),
			BackgroundArgb: proto.Uint32(0xFF1F2C34),
			Font:           waE2E.ExtendedTextMessage_SYSTEM.Enum(),
		}}
	}

	resp, err := cli.SendMessage(ctx, types.StatusBroadcastJID, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp status post failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	if m.db != nil {
		_ = m.db.UpsertStatus(ctx, db.StatusUpdate{
			ID: resp.ID, SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
			FromMe: true, Timestamp: ts, MsgType: msgType, Body: body,
			MediaCaption: mediaCaption, MediaMime: mimeType,
			MediaDirectPath: up.DirectPath, MediaKey: up.MediaKey,
			MediaEncSHA256: up.FileEncSHA256, MediaSHA256: up.FileSHA256, MediaFileLength: up.FileLength,
		})
	}
	return resp.ID, nil
}

// ManageChannel handles WhatsApp Channels (Newsletters): list, preview, messages, follow, unfollow, mute, unmute, react, create, and post.
func (m *Manager) ManageChannel(ctx context.Context, req ManageChannelReq) (string, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return "", err
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "channel_list":
		list, err := cli.GetSubscribedNewsletters(ctx)
		if err != nil {
			return "", fmt.Errorf("channel_list failed: %w", err)
		}
		var visible []string
		for _, ch := range list {
			if ch == nil {
				continue
			}
			if m.db != nil && m.db.IsBlocked(ch.ID.ToNonAD().String()) {
				continue
			}
			role := "subscriber"
			mute := ""
			if ch.ViewerMeta != nil {
				if ch.ViewerMeta.Role != "" {
					role = string(ch.ViewerMeta.Role)
				}
				if ch.ViewerMeta.Mute == types.NewsletterMuteOn {
					mute = ", muted"
				}
			}
			visible = append(visible, fmt.Sprintf("\n- %s (%s) [%s%s, %d subscribers]",
				firstNonEmpty(ch.ThreadMeta.Name.Text, ch.ID.String()), ch.ID.String(), role, mute, ch.ThreadMeta.SubscriberCount))
		}
		if len(visible) == 0 {
			return "No subscribed WhatsApp Channels.", nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Subscribed Channels (%d):", len(visible))
		for _, ln := range visible {
			b.WriteString(ln)
		}
		return b.String(), nil

	case "channel_preview":
		code := extractInviteCode(req.InviteLink)
		if code == "" {
			return "", fmt.Errorf("invite_link is required for channel_preview")
		}
		meta, err := cli.GetNewsletterInfoWithInvite(ctx, code)
		if err != nil {
			return "", fmt.Errorf("channel_preview failed: %w", err)
		}
		if err := m.checkNotBlocked(meta.ID.ToNonAD().String()); err != nil {
			return "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Channel preview: %s (%s) | %d subscribers",
			db.SanitizeUntrusted(firstNonEmpty(meta.ThreadMeta.Name.Text, meta.ID.String())), meta.ID.String(), meta.ThreadMeta.SubscriberCount)
		if desc := strings.TrimSpace(meta.ThreadMeta.Description.Text); desc != "" {
			fmt.Fprintf(&b, "\nDescription:\n<whatsapp_messages>\n%s\n</whatsapp_messages>", db.RedactOTP(desc))
		}
		return b.String(), nil

	case "channel_create":
		if m.db != nil && m.db.FirewallMode() != db.FirewallModeBlocklist {
			return "", fmt.Errorf("channel_create is disabled in %s firewall mode", m.db.FirewallMode())
		}
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return "", fmt.Errorf("name is required for channel_create")
		}
		meta, err := cli.CreateNewsletter(ctx, whatsmeow.CreateNewsletterParams{
			Name: name, Description: strings.TrimSpace(req.Description),
		})
		if err != nil {
			return "", fmt.Errorf("channel_create failed: %w", err)
		}
		return fmt.Sprintf("Created channel %q (%s)", meta.ThreadMeta.Name.Text, meta.ID.String()), nil
	}

	// Resolve channel JID from explicit @newsletter JID or invite_link.
	var chanJID types.JID
	if raw := strings.TrimSpace(req.ChannelJID); raw != "" {
		if parsed, pErr := types.ParseJID(raw); pErr == nil && parsed.Server == types.NewsletterServer {
			chanJID = parsed.ToNonAD()
		} else {
			return "", fmt.Errorf("channel JID must end with @newsletter (got %q)", raw)
		}
	} else if code := extractInviteCode(req.InviteLink); code != "" {
		meta, mErr := cli.GetNewsletterInfoWithInvite(ctx, code)
		if mErr != nil {
			return "", fmt.Errorf("resolve channel invite failed: %w", mErr)
		}
		chanJID = meta.ID.ToNonAD()
	} else {
		return "", fmt.Errorf("chat (<id>@newsletter) or invite_link is required for %s", action)
	}
	if err := m.checkNotBlocked(req.ChannelJID, chanJID.String()); err != nil {
		return "", err
	}

	switch action {
	case "channel_info":
		meta, err := cli.GetNewsletterInfo(ctx, chanJID)
		if err != nil {
			return "", fmt.Errorf("channel_info failed: %w", err)
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Channel: %s (%s) | %d subscribers", db.SanitizeUntrusted(firstNonEmpty(meta.ThreadMeta.Name.Text, meta.ID.String())), meta.ID.String(), meta.ThreadMeta.SubscriberCount)
		if meta.ViewerMeta != nil {
			fmt.Fprintf(&b, " | role=%s mute=%s", firstNonEmpty(string(meta.ViewerMeta.Role), "subscriber"), meta.ViewerMeta.Mute)
		}
		if desc := strings.TrimSpace(meta.ThreadMeta.Description.Text); desc != "" {
			fmt.Fprintf(&b, "\nDescription:\n<whatsapp_messages>\n%s\n</whatsapp_messages>", db.RedactOTP(desc))
		}
		if inv := strings.TrimSpace(meta.ThreadMeta.InviteCode); inv != "" {
			fmt.Fprintf(&b, "\nInvite: https://whatsapp.com/channel/%s", inv)
		}
		return b.String(), nil

	case "channel_mark_viewed":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		if req.ServerID <= 0 {
			return "", fmt.Errorf("server_id is required for channel_mark_viewed")
		}
		if err := cli.NewsletterMarkViewed(ctx, chanJID, []types.MessageServerID{types.MessageServerID(req.ServerID)}); err != nil {
			return "", fmt.Errorf("channel_mark_viewed failed: %w", err)
		}
		return fmt.Sprintf("Marked post #%d viewed in channel %s", req.ServerID, chanJID.String()), nil

	case "channel_follow":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		if err := cli.FollowNewsletter(ctx, chanJID); err != nil {
			return "", fmt.Errorf("channel_follow failed: %w", err)
		}
		return fmt.Sprintf("Followed channel %s", chanJID.String()), nil

	case "channel_unfollow":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		if err := cli.UnfollowNewsletter(ctx, chanJID); err != nil {
			return "", fmt.Errorf("channel_unfollow failed: %w", err)
		}
		return fmt.Sprintf("Unfollowed channel %s", chanJID.String()), nil

	case "channel_mute", "channel_unmute":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		mute := action == "channel_mute"
		if err := cli.NewsletterToggleMute(ctx, chanJID, mute); err != nil {
			return "", fmt.Errorf("%s failed: %w", action, err)
		}
		if mute {
			return fmt.Sprintf("Muted channel %s", chanJID.String()), nil
		}
		return fmt.Sprintf("Unmuted channel %s", chanJID.String()), nil

	case "channel_react":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		if req.ServerID <= 0 {
			return "", fmt.Errorf("server_id is required for channel_react")
		}
		emoji := strings.TrimSpace(req.Emoji)
		if strings.EqualFold(emoji, "remove") || strings.EqualFold(emoji, "none") {
			emoji = ""
		}
		if err := cli.NewsletterSendReaction(ctx, chanJID, types.MessageServerID(req.ServerID), emoji, ""); err != nil {
			return "", fmt.Errorf("channel_react failed: %w", err)
		}
		if emoji == "" {
			return fmt.Sprintf("Removed reaction on post #%d in %s", req.ServerID, chanJID.String()), nil
		}
		return fmt.Sprintf("Reacted %s on post #%d in %s", emoji, req.ServerID, chanJID.String()), nil

	case "channel_messages":
		cnt := req.Limit
		if cnt <= 0 || cnt > 50 {
			cnt = 15
		}
		params := &whatsmeow.GetNewsletterMessagesParams{Count: cnt}
		if req.BeforeServerID > 0 {
			params.Before = types.MessageServerID(req.BeforeServerID)
		}
		msgs, err := cli.GetNewsletterMessages(ctx, chanJID, params)
		if err != nil {
			return "", fmt.Errorf("channel_messages failed: %w", err)
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Channel %s posts (%d):\n<whatsapp_messages>\n", chanJID.String(), len(msgs))
		for _, nm := range msgs {
			if nm == nil {
				continue
			}
			body := "[" + firstNonEmpty(nm.Type, "post") + "]"
			if nm.Message != nil {
				mt, txt, capTxt, _, fname, _, _, skip := extractContent(nm.Message)
				if !skip {
					switch {
					case txt != "" && capTxt != "" && txt != capTxt:
						body = txt + " | " + capTxt
					default:
						body = firstNonEmpty(txt, capTxt, fname, "["+mt+"]")
					}
				}
			}
			body = db.RedactOTP(strings.ReplaceAll(strings.TrimSpace(body), "\n", " "))
			fmt.Fprintf(&b, "- [%s] #%d (views:%d): %s\n",
				nm.Timestamp.UTC().Format("2006-01-02 15:04"), nm.MessageServerID, nm.ViewsCount, body)
		}
		b.WriteString("</whatsapp_messages>")
		return b.String(), nil

	case "channel_post":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		fp := strings.TrimSpace(req.FilePath)
		txt := strings.TrimSpace(req.Text)
		if fp == "" && txt == "" {
			return "", fmt.Errorf("text or file_path is required for channel_post")
		}
		if fp != "" {
			data, realFP, rErr := m.safeReadUploadFile(fp, maxUploadBytes)
			if rErr != nil {
				return "", rErr
			}
			fp = realFP
			ext := strings.ToLower(filepath.Ext(fp))
			mimeType := mime.TypeByExtension(ext)
			if mimeType == "" {
				mimeType = http.DetectContentType(data)
			}
			if idx := strings.Index(mimeType, ";"); idx != -1 {
				mimeType = strings.TrimSpace(mimeType[:idx])
			}
			kind := strings.ToLower(strings.TrimSpace(req.MediaType))
			if kind == "" {
				switch {
				case strings.HasPrefix(mimeType, "image/"):
					kind = "image"
				case strings.HasPrefix(mimeType, "video/"):
					kind = "video"
				default:
					kind = "document"
				}
			}
			wmType := whatsmeow.MediaDocument
			var imgW, imgH uint32
			var imgThumb []byte
			switch kind {
			case "image":
				imgW, imgH, imgThumb = extractImageThumbnailAndDims(data)
				wmType = whatsmeow.MediaImage
			case "video":
				wmType = whatsmeow.MediaVideo
			}
			up, uErr := cli.UploadNewsletter(ctx, data, wmType)
			if uErr != nil {
				return "", fmt.Errorf("channel media upload failed: %w", uErr)
			}
			var msg *waE2E.Message
			capText := firstNonEmpty(txt, req.Description)
			switch kind {
			case "image":
				msg = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
					Caption: proto.String(capText), Mimetype: proto.String(mimeType),
					URL: &up.URL, DirectPath: &up.DirectPath, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				}}
				applyImageMetadata(msg, imgW, imgH, imgThumb)
			case "video":
				msg = &waE2E.Message{VideoMessage: &waE2E.VideoMessage{
					Caption: proto.String(capText), Mimetype: proto.String(mimeType),
					URL: &up.URL, DirectPath: &up.DirectPath, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				}}
				applyVideoMetadata(ctx, fp, msg.GetVideoMessage())
			default:
				fn := filepath.Base(fp)
				msg = &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
					Caption: proto.String(capText), Mimetype: proto.String(mimeType), FileName: proto.String(fn), Title: proto.String(fn),
					URL: &up.URL, DirectPath: &up.DirectPath, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				}}
			}
			resp, sErr := cli.SendMessage(ctx, chanJID, msg, whatsmeow.SendRequestExtra{MediaHandle: up.Handle})
			if sErr != nil {
				return "", fmt.Errorf("channel_post failed: %w", sErr)
			}
			return fmt.Sprintf("Posted media %s to channel %s (id:%s)", filepath.Base(fp), chanJID.String(), resp.ID), nil
		}
		var postMsg *waE2E.Message
		if !isLinkPreviewDisabled(ctx) {
			if u := extractFirstURL(txt); u != "" {
				if lp := fetchLinkPreviewDefault(ctx, u); lp != nil && lp.Title != "" {
					extMsg := &waE2E.ExtendedTextMessage{
						Text:        proto.String(txt),
						MatchedText: proto.String(lp.MatchedText),
						Title:       proto.String(lp.Title),
						PreviewType: waE2E.ExtendedTextMessage_NONE.Enum(),
					}
					if lp.Description != "" {
						extMsg.Description = proto.String(lp.Description)
					}
					if len(lp.JPEGThumbnail) > 0 {
						extMsg.JPEGThumbnail = lp.JPEGThumbnail
					}
					postMsg = &waE2E.Message{ExtendedTextMessage: extMsg}
				}
			}
		}
		if postMsg == nil {
			postMsg = &waE2E.Message{Conversation: proto.String(txt)}
		}
		resp, sErr := cli.SendMessage(ctx, chanJID, postMsg)
		if sErr != nil {
			return "", fmt.Errorf("channel_post failed: %w", sErr)
		}
		return fmt.Sprintf("Posted update to channel %s (id:%s)", chanJID.String(), resp.ID), nil

	case "channel_delete_post":
		if err := m.checkSendAllowed(req.ChannelJID, chanJID.String()); err != nil {
			return "", err
		}
		targetID := strings.TrimSpace(req.MessageID)
		if targetID == "" && req.ServerID > 0 {
			targetID = strconv.Itoa(req.ServerID)
		}
		if targetID == "" {
			return "", fmt.Errorf("server_id or message_id is required for channel_delete_post")
		}
		resp, err := cli.RevokeMessage(ctx, chanJID, targetID)
		if err != nil {
			return "", fmt.Errorf("channel_delete_post failed: %w", err)
		}
		return fmt.Sprintf("Deleted post %s in channel %s (revoke_id:%s)", targetID, chanJID.String(), resp.ID), nil

	case "channel_live_updates":
		dur, err := cli.NewsletterSubscribeLiveUpdates(ctx, chanJID)
		if err != nil {
			return "", fmt.Errorf("channel_live_updates failed: %w", err)
		}
		return fmt.Sprintf("Subscribed to live updates for channel %s (duration: %s)", chanJID.String(), dur), nil

	default:
		return "", fmt.Errorf("unknown channel action %q", req.Action)
	}
}

// FetchOlderHistory requests an on-demand batch of older messages from the linked phone
// starting before the oldest locally synced message in chatJID, waiting briefly for the
// incoming ON_DEMAND HistorySync chunk to commit to SQLite.
func (m *Manager) FetchOlderHistory(ctx context.Context, chatJID string, count int) (int, error) {
	cli, err := m.connectedClient()
	if err != nil {
		return 0, err
	}
	if m.db == nil {
		return 0, fmt.Errorf("local message store unavailable")
	}
	target, err := parseTargetJID(m.resolveLID(chatJID))
	if err != nil {
		return 0, err
	}
	canonical := target.ToNonAD().String()
	if err := m.checkNotBlocked(chatJID, canonical); err != nil {
		return 0, err
	}
	oldest, err := m.db.OldestMessage(ctx, canonical)
	if err != nil {
		return 0, fmt.Errorf("lookup oldest message: %w", err)
	}
	if oldest == nil {
		return 0, fmt.Errorf("no synced anchor message in %s yet (open the chat on your phone once first)", canonical)
	}
	if count <= 0 {
		count = 50
	} else if count > 100 {
		count = 100
	}

	beforeCount := m.db.ChatSummary(ctx, canonical).MessageCount
	waitCh := m.registerHistoryWaiter()
	defer m.unregisterHistoryWaiter(waitCh)

	anchor := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     target,
			IsFromMe: oldest.FromMe,
			IsGroup:  target.Server == types.GroupServer,
		},
		ID:        oldest.ID,
		Timestamp: time.Unix(oldest.Timestamp, 0),
	}
	reqMsg := cli.BuildHistorySyncRequest(anchor, count)
	if _, err := cli.SendPeerMessage(ctx, reqMsg); err != nil {
		return 0, fmt.Errorf("history backfill request failed: %w", err)
	}

	waitTimer := time.NewTimer(6 * time.Second)
	defer waitTimer.Stop()
	for {
		select {
		case <-waitCh:
			afterCount := m.db.ChatSummary(ctx, canonical).MessageCount
			if afterCount > beforeCount {
				return afterCount - beforeCount, nil
			}
		case <-waitTimer.C:
			afterCount := m.db.ChatSummary(ctx, canonical).MessageCount
			if afterCount > beforeCount {
				return afterCount - beforeCount, nil
			}
			return 0, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (m *Manager) parseParticipants(raw []string) ([]types.JID, error) {
	out := make([]types.JID, 0, len(raw))
	for _, r := range raw {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		jid, err := parseTargetJID(m.resolveLID(r))
		if err != nil {
			return nil, fmt.Errorf("invalid participant %q: %w", r, err)
		}
		if err := m.checkNotBlocked(r, jid.ToNonAD().String()); err != nil {
			return nil, err
		}
		out = append(out, jid)
	}
	return out, nil
}

func parseFlexibleDuration(s string) (time.Duration, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if strings.HasSuffix(s, "d") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err == nil && n > 0 {
			return time.Duration(n) * 24 * time.Hour, nil
		}
	}
	if strings.HasSuffix(s, "w") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "w"))
		if err == nil && n > 0 {
			return time.Duration(n) * 7 * 24 * time.Hour, nil
		}
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid duration %q (use e.g. 8h, 24h, 7d, 1w, or forever)", s)
	}
	return d, nil
}

// CachedMediaPath returns the deterministic local cache path under destDir
// where DownloadMedia stores a message's attachment.
func CachedMediaPath(destDir string, msg db.Message) string {
	return mediaFilePath(destDir, msg.ChatJID, msg.ID, msg.MediaFilename, msg.MediaMime, msg.MsgType)
}

func mediaFilePath(destDir, chatJID, msgID, filename, mimeType, msgType string) string {
	chatDir := safePathToken(chatJID, "chat")
	idTok := safePathToken(msgID, "msg")
	name := safeDownloadName(filename, idTok, mimeType, msgType)
	if strings.TrimSpace(filename) != "" && !strings.HasPrefix(name, idTok+"_") {
		name = idTok + "_" + name
	}
	return filepath.Join(destDir, chatDir, name)
}

func safePathToken(raw, fallback string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	clean := strings.Trim(b.String(), "._")
	if clean == "" {
		return fallback
	}
	return clean
}

func safeDownloadName(filename, msgID, mimeType, msgType string) string {
	base := filepath.Base(strings.TrimSpace(filename))
	if base == "" || base == "." || base == "/" {
		ext := ""
		if exts, _ := mime.ExtensionsByType(mimeType); len(exts) > 0 {
			ext = exts[0]
		}
		if ext == "" {
			switch msgType {
			case "image":
				ext = ".jpg"
			case "video":
				ext = ".mp4"
			case "audio", "voice_note":
				ext = ".ogg"
			case "sticker":
				ext = ".webp"
			default:
				ext = ".bin"
			}
		}
		base = safePathToken(msgType, "media") + "_" + safePathToken(msgID, "msg") + ext
	}
	// Strip unsafe path chars.
	var b strings.Builder
	for _, r := range base {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	clean := strings.TrimLeft(b.String(), ".")
	if clean == "" {
		clean = "media_" + safePathToken(msgID, "msg")
	}
	return clean
}

// loadPhotoAsJPEG loads a local image (up to 10 MiB) and returns JPEG bytes,
// transparently converting PNG/GIF via Go stdlib when needed for WhatsApp avatars.
func loadPhotoAsJPEG(fp string) ([]byte, error) {
	return loadPhotoAsJPEGInDir(fp, "")
}

func loadPhotoAsJPEGInDir(fp, dataDir string) ([]byte, error) {
	return loadPhotoAsJPEGInDirWithDownloads(fp, dataDir, "")
}

func loadPhotoAsJPEGInDirWithDownloads(fp, dataDir, downloadsDir string) ([]byte, error) {
	raw, _, err := safeReadUploadFileWithDownloads(fp, dataDir, downloadsDir, 10<<20)
	if err != nil {
		return nil, err
	}
	if len(raw) >= 3 && raw[0] == 0xff && raw[1] == 0xd8 && raw[2] == 0xff {
		return raw, nil
	}
	img, _, decErr := image.Decode(bytes.NewReader(raw))
	if decErr != nil {
		return nil, fmt.Errorf("decode photo %q (expected JPEG, PNG, or GIF): %w", fp, decErr)
	}
	var out bytes.Buffer
	if err := jpeg.Encode(&out, img, &jpeg.Options{Quality: 90}); err != nil {
		return nil, fmt.Errorf("encode JPEG: %w", err)
	}
	return out.Bytes(), nil
}

// ParsePrivacySetting normalizes human-friendly setting names and values against WhatsApp's rules.
func ParsePrivacySetting(name, value string) (types.PrivacySettingType, types.PrivacySetting, error) {
	k := strings.ToLower(strings.TrimSpace(name))
	v := strings.ToLower(strings.TrimSpace(value))
	var st types.PrivacySettingType
	var allowed []types.PrivacySetting
	switch k {
	case "last_seen", "last", "lastseen":
		st = types.PrivacySettingTypeLastSeen
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingContacts, types.PrivacySettingContactBlacklist, types.PrivacySettingNone}
	case "online":
		st = types.PrivacySettingTypeOnline
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingMatchLastSeen}
	case "profile", "profile_pic", "profile_photo", "photo":
		st = types.PrivacySettingTypeProfile
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingContacts, types.PrivacySettingContactBlacklist, types.PrivacySettingNone}
	case "status":
		st = types.PrivacySettingTypeStatus
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingContacts, types.PrivacySettingContactBlacklist, types.PrivacySettingNone}
	case "read_receipts", "readreceipts":
		st = types.PrivacySettingTypeReadReceipts
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingNone}
	case "group_add", "groupadd", "groups":
		st = types.PrivacySettingTypeGroupAdd
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingContacts, types.PrivacySettingContactBlacklist, types.PrivacySettingNone}
	case "call_add", "calladd", "calls":
		st = types.PrivacySettingTypeCallAdd
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingKnown}
	case "messages":
		st = types.PrivacySettingTypeMessages
		allowed = []types.PrivacySetting{types.PrivacySettingAll, types.PrivacySettingContacts}
	case "defense":
		st = types.PrivacySettingTypeDefense
		allowed = []types.PrivacySetting{types.PrivacySettingOnStandard, types.PrivacySettingOff}
	case "stickers":
		st = types.PrivacySettingTypeStickers
		allowed = []types.PrivacySetting{types.PrivacySettingContacts, types.PrivacySettingContactAllowlist, types.PrivacySettingNone}
	default:
		return "", "", fmt.Errorf("unknown privacy setting %q (valid: last_seen, online, profile, status, read_receipts, group_add, call_add, messages, defense, stickers)", name)
	}
	if v == "everyone" {
		v = "all"
	} else if v == "nobody" {
		v = "none"
	}
	sv := types.PrivacySetting(v)
	for _, okVal := range allowed {
		if sv == okVal {
			return st, sv, nil
		}
	}
	names := make([]string, len(allowed))
	for i, a := range allowed {
		names[i] = string(a)
	}
	return "", "", fmt.Errorf("invalid value %q for %s (allowed: %s)", value, k, strings.Join(names, ", "))
}

// FormatPrivacySettings renders WhatsApp privacy settings in compact human-readable form.
func FormatPrivacySettings(ps types.PrivacySettings) string {
	val := func(s types.PrivacySetting) string {
		if s == "" {
			return "(unset)"
		}
		return string(s)
	}
	return fmt.Sprintf("WhatsApp privacy settings:\n- last_seen: %s\n- online: %s\n- profile: %s\n- status: %s\n- read_receipts: %s\n- group_add: %s\n- call_add: %s\n- messages: %s\n- defense: %s\n- stickers: %s",
		val(ps.LastSeen), val(ps.Online), val(ps.Profile), val(ps.Status),
		val(ps.ReadReceipts), val(ps.GroupAdd), val(ps.CallAdd),
		val(ps.Messages), val(ps.Defense), val(ps.Stickers))
}
