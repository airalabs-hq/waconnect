package wa

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func defaultMediaMime(mimeType, fallback string) string {
	return firstNonEmpty(mimeType, fallback)
}

func formatProductParts(pm *waE2E.ProductMessage) (parts []string, mimeType string, mm mediaMeta) {
	if pm == nil {
		return nil, "", mediaMeta{}
	}
	prod := pm.GetProduct()
	if prod != nil {
		if title := strings.TrimSpace(prod.GetTitle()); title != "" {
			parts = append(parts, title)
		}
		if prod.GetPriceAmount1000() > 0 {
			price := fmt.Sprintf("%s %.2f", firstNonEmpty(prod.GetCurrencyCode(), ""), float64(prod.GetPriceAmount1000())/1000.0)
			parts = append(parts, strings.TrimSpace(price))
		}
	}
	pmBody := strings.TrimSpace(pm.GetBody())
	prodDesc := strings.TrimSpace(prod.GetDescription())
	if pmBody != "" {
		parts = append(parts, pmBody)
	}
	if prodDesc != "" && prodDesc != pmBody {
		parts = append(parts, prodDesc)
	}
	if prod != nil {
		if u := strings.TrimSpace(prod.GetURL()); u != "" {
			parts = append(parts, u)
		}
		if im := prod.GetProductImage(); im != nil {
			mimeType = defaultMediaMime(im.GetMimetype(), "image/jpeg")
			mm = mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}
		}
	}
	if ft := strings.TrimSpace(pm.GetFooter()); ft != "" {
		parts = append(parts, ft)
	}
	return parts, mimeType, mm
}

// extractRichContent extracts human-readable content, button/list metadata, and optional
// header media pointers from WhatsApp Business templates, interactive cards/carousels,
// buttons, lists, interactive replies, products, orders, albums, live locations, and events.
func extractRichContent(msg *waE2E.Message) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	switch {
	case msg.GetTemplateMessage() != nil:
		return extractTemplateContent(msg.GetTemplateMessage())
	case msg.GetInteractiveMessage() != nil:
		return extractInteractiveContent(msg.GetInteractiveMessage())
	case msg.GetButtonsMessage() != nil:
		return extractButtonsContent(msg.GetButtonsMessage())
	case msg.GetListMessage() != nil:
		return extractListContent(msg.GetListMessage())
	case msg.GetTemplateButtonReplyMessage() != nil:
		r := msg.GetTemplateButtonReplyMessage()
		txt := firstNonEmpty(r.GetSelectedDisplayText(), r.GetSelectedID(), "button")
		if id := strings.TrimSpace(r.GetSelectedID()); id != "" && id != txt {
			txt = fmt.Sprintf("%s (id:%s)", txt, id)
		}
		return "text", "[Button reply: " + txt + "]", "", "", "", r.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetButtonsResponseMessage() != nil:
		r := msg.GetButtonsResponseMessage()
		txt := firstNonEmpty(r.GetSelectedDisplayText(), r.GetSelectedButtonID(), "button")
		if id := strings.TrimSpace(r.GetSelectedButtonID()); id != "" && id != txt {
			txt = fmt.Sprintf("%s (id:%s)", txt, id)
		}
		return "text", "[Button reply: " + txt + "]", "", "", "", r.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetListResponseMessage() != nil:
		r := msg.GetListResponseMessage()
		rowID := strings.TrimSpace(r.GetSingleSelectReply().GetSelectedRowID())
		txt := firstNonEmpty(r.GetTitle(), r.GetDescription(), rowID, "selection")
		if rowID != "" && rowID != txt {
			txt = fmt.Sprintf("%s (id:%s)", txt, rowID)
		}
		return "text", "[List reply: " + txt + "]", "", "", "", r.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetInteractiveResponseMessage() != nil:
		r := msg.GetInteractiveResponseMessage()
		nf := r.GetNativeFlowResponseMessage()
		txt := firstNonEmpty(r.GetBody().GetText(), nf.GetName(), nf.GetParamsJSON(), "response")
		return "text", "[Interactive reply: " + txt + "]", "", "", "", r.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetLiveLocationMessage() != nil:
		lm := msg.GetLiveLocationMessage()
		label := firstNonEmpty(lm.GetCaption(), "live pin")
		return "location", fmt.Sprintf("[Live Location: %s (%.5f, %.5f)]", label, lm.GetDegreesLatitude(), lm.GetDegreesLongitude()),
			"", "", "", lm.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetEventMessage() != nil:
		ev := msg.GetEventMessage()
		var parts []string
		name := firstNonEmpty(ev.GetName(), "Event")
		if ev.GetIsCanceled() {
			name = "Cancelled: " + name
		}
		parts = append(parts, name)
		if st := ev.GetStartTime(); st > 0 {
			parts = append(parts, time.Unix(st, 0).UTC().Format("2006-01-02 15:04 UTC"))
		}
		if desc := strings.TrimSpace(ev.GetDescription()); desc != "" {
			parts = append(parts, desc)
		}
		if link := strings.TrimSpace(ev.GetJoinLink()); link != "" {
			parts = append(parts, link)
		}
		return "event", "[Event: " + strings.Join(parts, " | ") + "]", "", "", "", ev.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetAlbumMessage() != nil:
		am := msg.GetAlbumMessage()
		imgs, vids := am.GetExpectedImageCount(), am.GetExpectedVideoCount()
		var counts []string
		if imgs > 0 {
			counts = append(counts, fmt.Sprintf("%d photo(s)", imgs))
		}
		if vids > 0 {
			counts = append(counts, fmt.Sprintf("%d video(s)", vids))
		}
		label := "[Album]"
		if len(counts) > 0 {
			label = "[Album: " + strings.Join(counts, ", ") + "]"
		}
		return "album", label, "", "", "", am.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetProductMessage() != nil:
		pm := msg.GetProductMessage()
		parts, mimeType, mm := formatProductParts(pm)
		return "template", "[Product: " + firstNonEmpty(strings.Join(parts, " | "), "item") + "]", "", mimeType, "", pm.GetContextInfo().GetStanzaID(), mm, true
	case msg.GetOrderMessage() != nil:
		om := msg.GetOrderMessage()
		var parts []string
		if id := strings.TrimSpace(om.GetOrderID()); id != "" {
			parts = append(parts, "#"+id)
		}
		if title := firstNonEmpty(om.GetOrderTitle(), om.GetMessage()); title != "" {
			parts = append(parts, title)
		}
		if om.GetItemCount() > 0 {
			parts = append(parts, fmt.Sprintf("%d item(s)", om.GetItemCount()))
		}
		if om.GetTotalAmount1000() > 0 {
			parts = append(parts, strings.TrimSpace(fmt.Sprintf("%s %.2f", om.GetTotalCurrencyCode(), float64(om.GetTotalAmount1000())/1000.0)))
		}
		return "template", "[Order: " + firstNonEmpty(strings.Join(parts, " | "), "order") + "]", "", "", "", om.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetCommentMessage() != nil:
		cm := msg.GetCommentMessage()
		replyTo = cm.GetTargetMessageKey().GetID()
		if inner := cm.GetMessage(); inner != nil {
			mt, b, capTxt, mi, fn, _, mm, skip := extractContent(inner)
			if !skip {
				if mt == "text" && b != "" {
					return "text", "[Comment] " + b, capTxt, mi, fn, replyTo, mm, true
				}
				return mt, b, capTxt, mi, fn, replyTo, mm, true
			}
		}
		return "text", "[Comment]", "", "", "", replyTo, mediaMeta{}, true
	case msg.GetGroupInviteMessage() != nil:
		gi := msg.GetGroupInviteMessage()
		var parts []string
		parts = append(parts, firstNonEmpty(gi.GetGroupName(), gi.GetGroupJID(), "Group"))
		if code := strings.TrimSpace(gi.GetInviteCode()); code != "" {
			parts = append(parts, "code:"+code)
		}
		if gid := strings.TrimSpace(gi.GetGroupJID()); gid != "" {
			parts = append(parts, "jid:"+gid)
		}
		if capTxt := strings.TrimSpace(gi.GetCaption()); capTxt != "" {
			parts = append(parts, capTxt)
		}
		return "text", "[Group Invite: " + strings.Join(parts, " | ") + "]", "", "", "", gi.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetHighlyStructuredMessage() != nil:
		hsm := msg.GetHighlyStructuredMessage()
		if hydrated := hsm.GetHydratedHsm(); hydrated != nil {
			return extractTemplateContent(hydrated)
		}
		var parts []string
		if el := strings.TrimSpace(hsm.GetElementName()); el != "" {
			parts = append(parts, el)
		}
		if len(hsm.GetParams()) > 0 {
			parts = append(parts, strings.Join(hsm.GetParams(), " "))
		}
		if len(parts) == 0 {
			return "", "", "", "", "", "", mediaMeta{}, false
		}
		return "template", "[Template: " + strings.Join(parts, " | ") + "]", "", "", "", "", mediaMeta{}, true
	case msg.GetStickerPackMessage() != nil:
		sp := msg.GetStickerPackMessage()
		name := firstNonEmpty(sp.GetName(), sp.GetPublisher(), "pack")
		return "sticker", "[Sticker pack: " + name + "]", sp.GetCaption(), "", "", sp.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetScheduledCallCreationMessage() != nil:
		sc := msg.GetScheduledCallCreationMessage()
		var parts []string
		parts = append(parts, firstNonEmpty(sc.GetTitle(), "Call"))
		if ts := sc.GetScheduledTimestampMS() / 1000; ts > 0 {
			parts = append(parts, time.Unix(ts, 0).UTC().Format("2006-01-02 15:04 UTC"))
		}
		return "call", "[Scheduled call: " + strings.Join(parts, " | ") + "]", "", "", "", "", mediaMeta{}, true
	case msg.GetNewsletterAdminInviteMessage() != nil:
		ni := msg.GetNewsletterAdminInviteMessage()
		label := firstNonEmpty(ni.GetNewsletterName(), ni.GetNewsletterJID(), "Channel")
		return "text", "[Channel invite: " + label + "]", ni.GetCaption(), "", "", ni.GetContextInfo().GetStanzaID(), mediaMeta{}, true
	case msg.GetRequestPaymentMessage() != nil:
		rp := msg.GetRequestPaymentMessage()
		var parts []string
		if rp.GetAmount1000() > 0 {
			parts = append(parts, strings.TrimSpace(fmt.Sprintf("%s %.2f", rp.GetCurrencyCodeIso4217(), float64(rp.GetAmount1000())/1000.0)))
		}
		if note := rp.GetNoteMessage(); note != nil {
			if _, b, c, _, _, _, _, skip := extractContent(note); !skip {
				if txt := firstNonEmpty(b, c); txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		return "template", "[Payment request: " + firstNonEmpty(strings.Join(parts, " | "), "payment") + "]", "", "", "", "", mediaMeta{}, true
	case msg.GetSendPaymentMessage() != nil:
		sp := msg.GetSendPaymentMessage()
		noteTxt := ""
		if note := sp.GetNoteMessage(); note != nil {
			if _, b, c, _, _, _, _, skip := extractContent(note); !skip {
				noteTxt = firstNonEmpty(b, c)
			}
		}
		if noteTxt != "" {
			return "template", "[Payment sent: " + noteTxt + "]", "", "", "", "", mediaMeta{}, true
		}
		return "template", "[Payment sent]", "", "", "", "", mediaMeta{}, true
	default:
		return "", "", "", "", "", "", mediaMeta{}, false
	}
}

// ignoredNonContentProtoFields lists pure protocol, crypto, sync, and envelope fields
// that are NOT user-visible standalone chat messages and must remain skipped.
var ignoredNonContentProtoFields = map[string]bool{
	"messageContextInfo":                         true,
	"senderKeyDistributionMessage":               true,
	"fastRatchetKeySenderKeyDistributionMessage": true,
	"protocolMessage":                            true,
	"chat":                                       true,
	"call":                                       true,
	"reactionMessage":                            true,
	"encReactionMessage":                         true,
	"pollUpdateMessage":                          true,
	"keepInChatMessage":                          true,
	"pinInChatMessage":                           true,
	"encEventResponseMessage":                    true,
	"encCommentMessage":                          true,
	"placeholderMessage":                         true,
	"stickerSyncRmrMessage":                      true,
	"groupRootKeyShare":                          true,
	"rootSecretDistributeMessage":                true,
	"messageHistoryBundle":                       true,
	"messageHistoryNotice":                       true,
	"secretEncryptedMessage":                     true,
	"statusLinkPreviewMetadata":                  true,
	"statusNotificationMessage":                  true,
	"acp2SettingMessage":                         true,
	"botPlatformRegistrationSuccessMessage":      true,
	"botGroupParticipantMessage":                 true,
	"scheduledCallEditMessage":                   true,
	"vpcRequestMessage":                          true,
}

// extractUnknownMessageFallback detects any populated, unrecognized user-visible protobuf
// field on waE2E.Message so future WhatsApp message types produce a visible placeholder
// instead of silently disappearing from chat history.
func extractUnknownMessageFallback(msg *waE2E.Message) (msgType, body string, ok bool) {
	if msg == nil {
		return "", "", false
	}
	var foundName string
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		name := string(fd.Name())
		if ignoredNonContentProtoFields[name] {
			return true
		}
		foundName = name
		return false
	})
	if foundName == "" {
		return "", "", false
	}
	return "unsupported", "[Unsupported message: " + humanizeProtoField(foundName) + "]", true
}

func humanizeProtoField(name string) string {
	s := strings.TrimSuffix(strings.TrimSuffix(name, "Message"), "Messsage")
	if s == "" {
		s = name
	}
	var b strings.Builder
	for i, r := range s {
		if i > 0 && unicode.IsUpper(r) {
			b.WriteByte(' ')
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return strings.TrimSpace(b.String())
}

func extractTemplateContent(tm *waE2E.TemplateMessage) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	if tm == nil {
		return "", "", "", "", "", "", mediaMeta{}, false
	}
	replyTo = tm.GetContextInfo().GetStanzaID()
	if im := tm.GetInteractiveMessageTemplate(); im != nil {
		mt, b, c, mi, fn, r2, mm, ok2 := extractInteractiveContent(im)
		if r2 == "" {
			r2 = replyTo
		}
		return mt, b, c, mi, fn, r2, mm, ok2
	}
	ht := tm.GetHydratedTemplate()
	if ht == nil {
		ht = tm.GetHydratedFourRowTemplate()
	}
	if ht != nil {
		var parts []string
		if title := strings.TrimSpace(ht.GetHydratedTitleText()); title != "" {
			parts = append(parts, title)
		}
		if im := ht.GetImageMessage(); im != nil {
			mime = defaultMediaMime(im.GetMimetype(), "image/jpeg")
			media = mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}
			if c := strings.TrimSpace(im.GetCaption()); c != "" {
				caption = c
			}
		} else if vm := ht.GetVideoMessage(); vm != nil {
			mime = defaultMediaMime(vm.GetMimetype(), "video/mp4")
			media = mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}
			if c := strings.TrimSpace(vm.GetCaption()); c != "" {
				caption = c
			}
		} else if dm := ht.GetDocumentMessage(); dm != nil {
			mime = defaultMediaMime(dm.GetMimetype(), "application/octet-stream")
			filename = firstNonEmpty(dm.GetFileName(), dm.GetTitle())
			media = mediaMeta{dm.GetDirectPath(), dm.GetMediaKey(), dm.GetFileEncSHA256(), dm.GetFileSHA256(), dm.GetFileLength()}
			if filename != "" {
				parts = append(parts, "[document: "+filename+"]")
			}
			if c := strings.TrimSpace(dm.GetCaption()); c != "" {
				caption = c
			}
		} else if lm := ht.GetLocationMessage(); lm != nil {
			parts = append(parts, fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(lm.GetName(), lm.GetAddress(), "pin"), lm.GetDegreesLatitude(), lm.GetDegreesLongitude()))
		}
		if content := strings.TrimSpace(ht.GetHydratedContentText()); content != "" {
			parts = append(parts, content)
		}
		if footer := strings.TrimSpace(ht.GetHydratedFooterText()); footer != "" {
			parts = append(parts, footer)
		}
		if btns := formatHydratedButtons(ht.GetHydratedButtons()); btns != "" {
			parts = append(parts, btns)
		}
		body = strings.Join(parts, " | ")
		if body == "" && caption == "" {
			body = "[Template message]"
		}
		return "template", body, caption, mime, filename, replyTo, media, true
	}
	if fr := tm.GetFourRowTemplate(); fr != nil {
		var parts []string
		if hsm := fr.GetHighlyStructuredMessage(); hsm != nil && len(hsm.GetParams()) > 0 {
			parts = append(parts, strings.Join(hsm.GetParams(), " "))
		}
		if c := fr.GetContent(); c != nil {
			if len(c.GetParams()) > 0 {
				parts = append(parts, strings.Join(c.GetParams(), " "))
			} else if el := strings.TrimSpace(c.GetElementName()); el != "" {
				parts = append(parts, el)
			}
		}
		if f := fr.GetFooter(); f != nil && len(f.GetParams()) > 0 {
			parts = append(parts, strings.Join(f.GetParams(), " "))
		}
		if im := fr.GetImageMessage(); im != nil {
			mime = defaultMediaMime(im.GetMimetype(), "image/jpeg")
			media = mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}
			if c := strings.TrimSpace(im.GetCaption()); c != "" {
				caption = c
			}
		} else if vm := fr.GetVideoMessage(); vm != nil {
			mime = defaultMediaMime(vm.GetMimetype(), "video/mp4")
			media = mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}
			if c := strings.TrimSpace(vm.GetCaption()); c != "" {
				caption = c
			}
		} else if dm := fr.GetDocumentMessage(); dm != nil {
			mime = defaultMediaMime(dm.GetMimetype(), "application/octet-stream")
			filename = firstNonEmpty(dm.GetFileName(), dm.GetTitle())
			media = mediaMeta{dm.GetDirectPath(), dm.GetMediaKey(), dm.GetFileEncSHA256(), dm.GetFileSHA256(), dm.GetFileLength()}
			if filename != "" {
				parts = append(parts, "[document: "+filename+"]")
			}
			if c := strings.TrimSpace(dm.GetCaption()); c != "" {
				caption = c
			}
		}
		body = firstNonEmpty(strings.Join(parts, " | "), "[Template message]")
		return "template", body, caption, mime, filename, replyTo, media, true
	}
	return "template", "[Template message]", "", "", "", replyTo, mediaMeta{}, true
}

func formatHydratedButtons(buttons []*waE2E.HydratedTemplateButton) string {
	var out []string
	for _, b := range buttons {
		if b == nil {
			continue
		}
		switch {
		case b.GetQuickReplyButton() != nil:
			qr := b.GetQuickReplyButton()
			lbl := firstNonEmpty(qr.GetDisplayText(), qr.GetID())
			if lbl == "" {
				continue
			}
			if id := strings.TrimSpace(qr.GetID()); id != "" && id != lbl {
				out = append(out, fmt.Sprintf("[Button: %s (id:%s)]", lbl, id))
			} else {
				out = append(out, fmt.Sprintf("[Button: %s]", lbl))
			}
		case b.GetUrlButton() != nil:
			ub := b.GetUrlButton()
			lbl := firstNonEmpty(ub.GetDisplayText(), "Link")
			if u := strings.TrimSpace(ub.GetURL()); u != "" {
				out = append(out, fmt.Sprintf("[Link: %s -> %s]", lbl, u))
			} else {
				out = append(out, fmt.Sprintf("[Link: %s]", lbl))
			}
		case b.GetCallButton() != nil:
			cb := b.GetCallButton()
			lbl := firstNonEmpty(cb.GetDisplayText(), "Call")
			if p := strings.TrimSpace(cb.GetPhoneNumber()); p != "" {
				out = append(out, fmt.Sprintf("[Call: %s (%s)]", lbl, p))
			} else {
				out = append(out, fmt.Sprintf("[Call: %s]", lbl))
			}
		}
	}
	return strings.Join(out, " ")
}

func extractInteractiveContent(im *waE2E.InteractiveMessage) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	return extractInteractiveContentDepth(im, 0)
}

func extractInteractiveContentDepth(im *waE2E.InteractiveMessage, depth int) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	if im == nil || depth > 4 {
		return "", "", "", "", "", "", mediaMeta{}, false
	}
	replyTo = im.GetContextInfo().GetStanzaID()
	var parts []string
	if hdr := im.GetHeader(); hdr != nil {
		if t := strings.TrimSpace(hdr.GetTitle()); t != "" {
			parts = append(parts, t)
		}
		if sub := strings.TrimSpace(hdr.GetSubtitle()); sub != "" {
			parts = append(parts, sub)
		}
		if img := hdr.GetImageMessage(); img != nil {
			mime = defaultMediaMime(img.GetMimetype(), "image/jpeg")
			media = mediaMeta{img.GetDirectPath(), img.GetMediaKey(), img.GetFileEncSHA256(), img.GetFileSHA256(), img.GetFileLength()}
			if c := strings.TrimSpace(img.GetCaption()); c != "" {
				caption = c
			}
		} else if vid := hdr.GetVideoMessage(); vid != nil {
			mime = defaultMediaMime(vid.GetMimetype(), "video/mp4")
			media = mediaMeta{vid.GetDirectPath(), vid.GetMediaKey(), vid.GetFileEncSHA256(), vid.GetFileSHA256(), vid.GetFileLength()}
			if c := strings.TrimSpace(vid.GetCaption()); c != "" {
				caption = c
			}
		} else if doc := hdr.GetDocumentMessage(); doc != nil {
			mime = defaultMediaMime(doc.GetMimetype(), "application/octet-stream")
			filename = firstNonEmpty(doc.GetFileName(), doc.GetTitle())
			media = mediaMeta{doc.GetDirectPath(), doc.GetMediaKey(), doc.GetFileEncSHA256(), doc.GetFileSHA256(), doc.GetFileLength()}
			if filename != "" {
				parts = append(parts, "[document: "+filename+"]")
			}
			if c := strings.TrimSpace(doc.GetCaption()); c != "" {
				caption = c
			}
		} else if loc := hdr.GetLocationMessage(); loc != nil {
			parts = append(parts, fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(loc.GetName(), loc.GetAddress(), "pin"), loc.GetDegreesLatitude(), loc.GetDegreesLongitude()))
		} else if prod := hdr.GetProductMessage(); prod != nil {
			pParts, pMime, pMedia := formatProductParts(prod)
			if len(pParts) > 0 {
				parts = append(parts, pParts...)
			}
			if pMedia.directPath != "" {
				mime = pMime
				media = pMedia
			}
		}
	}
	if b := strings.TrimSpace(im.GetBody().GetText()); b != "" {
		parts = append(parts, b)
	}
	if f := strings.TrimSpace(im.GetFooter().GetText()); f != "" {
		parts = append(parts, f)
	}
	if nf := im.GetNativeFlowMessage(); nf != nil {
		if btns := formatNativeFlowButtons(nf.GetButtons()); btns != "" {
			parts = append(parts, btns)
		}
	}
	if car := im.GetCarouselMessage(); car != nil && len(car.GetCards()) > 0 {
		var cards []string
		for i, card := range car.GetCards() {
			if i >= 6 {
				cards = append(cards, fmt.Sprintf("(+%d more cards)", len(car.GetCards())-6))
				break
			}
			_, cb, _, cmime, cfn, _, cmedia, cok := extractInteractiveContentDepth(card, depth+1)
			if cok && cb != "" {
				cards = append(cards, fmt.Sprintf("Card %d: %s", i+1, cb))
			}
			if media.directPath == "" && cmedia.directPath != "" {
				media, mime, filename = cmedia, cmime, cfn
			}
		}
		if len(cards) > 0 {
			parts = append(parts, strings.Join(cards, " ; "))
		}
	}
	body = firstNonEmpty(strings.Join(parts, " | "), "[Interactive message]")
	return "template", body, caption, mime, filename, replyTo, media, true
}

func formatNativeFlowButtons(buttons []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton) string {
	var out []string
	for _, b := range buttons {
		if b == nil {
			continue
		}
		name := strings.TrimSpace(b.GetName())
		var p map[string]any
		if raw := strings.TrimSpace(b.GetButtonParamsJSON()); raw != "" {
			_ = json.Unmarshal([]byte(raw), &p)
		}
		str := func(keys ...string) string {
			for _, k := range keys {
				if v, ok := p[k]; ok {
					if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
						return strings.TrimSpace(s)
					}
				}
			}
			return ""
		}
		label := str("display_text", "title", "flow_cta", "text")
		id := str("id", "flow_id", "copy_code")
		u := str("url", "merchant_url")
		phone := str("phone_number")
		switch {
		case u != "":
			out = append(out, fmt.Sprintf("[Link: %s -> %s]", firstNonEmpty(label, name, "Link"), u))
		case phone != "":
			out = append(out, fmt.Sprintf("[Call: %s (%s)]", firstNonEmpty(label, name, "Call"), phone))
		case label != "" && id != "" && id != label:
			out = append(out, fmt.Sprintf("[Button: %s (id:%s)]", label, id))
		case label != "":
			out = append(out, fmt.Sprintf("[Button: %s]", label))
		case name != "":
			out = append(out, fmt.Sprintf("[Button: %s]", name))
		}
	}
	return strings.Join(out, " ")
}

func extractButtonsContent(bm *waE2E.ButtonsMessage) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	if bm == nil {
		return "", "", "", "", "", "", mediaMeta{}, false
	}
	replyTo = bm.GetContextInfo().GetStanzaID()
	var parts []string
	if t := strings.TrimSpace(bm.GetText()); t != "" {
		parts = append(parts, t)
	}
	if im := bm.GetImageMessage(); im != nil {
		mime = defaultMediaMime(im.GetMimetype(), "image/jpeg")
		media = mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}
		caption = strings.TrimSpace(im.GetCaption())
	} else if vm := bm.GetVideoMessage(); vm != nil {
		mime = defaultMediaMime(vm.GetMimetype(), "video/mp4")
		media = mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}
		caption = strings.TrimSpace(vm.GetCaption())
	} else if dm := bm.GetDocumentMessage(); dm != nil {
		mime = defaultMediaMime(dm.GetMimetype(), "application/octet-stream")
		filename = firstNonEmpty(dm.GetFileName(), dm.GetTitle())
		media = mediaMeta{dm.GetDirectPath(), dm.GetMediaKey(), dm.GetFileEncSHA256(), dm.GetFileSHA256(), dm.GetFileLength()}
		if filename != "" {
			parts = append(parts, "[document: "+filename+"]")
		}
		caption = strings.TrimSpace(dm.GetCaption())
	} else if lm := bm.GetLocationMessage(); lm != nil {
		parts = append(parts, fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(lm.GetName(), lm.GetAddress(), "pin"), lm.GetDegreesLatitude(), lm.GetDegreesLongitude()))
	}
	if ct := strings.TrimSpace(bm.GetContentText()); ct != "" {
		parts = append(parts, ct)
	}
	if ft := strings.TrimSpace(bm.GetFooterText()); ft != "" {
		parts = append(parts, ft)
	}
	var btns []string
	for _, b := range bm.GetButtons() {
		if b == nil {
			continue
		}
		lbl := firstNonEmpty(b.GetButtonText().GetDisplayText(), b.GetNativeFlowInfo().GetName(), b.GetButtonID())
		if lbl == "" {
			continue
		}
		if id := strings.TrimSpace(b.GetButtonID()); id != "" && id != lbl {
			btns = append(btns, fmt.Sprintf("[Button: %s (id:%s)]", lbl, id))
		} else {
			btns = append(btns, fmt.Sprintf("[Button: %s]", lbl))
		}
	}
	if len(btns) > 0 {
		parts = append(parts, "[Buttons] "+strings.Join(btns, " "))
	}
	body = firstNonEmpty(strings.Join(parts, " | "), "[Buttons message]")
	return "template", body, caption, mime, filename, replyTo, media, true
}

func extractListContent(lm *waE2E.ListMessage) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, ok bool) {
	if lm == nil {
		return "", "", "", "", "", "", mediaMeta{}, false
	}
	replyTo = lm.GetContextInfo().GetStanzaID()
	var parts []string
	if t := strings.TrimSpace(lm.GetTitle()); t != "" {
		parts = append(parts, t)
	}
	if d := strings.TrimSpace(lm.GetDescription()); d != "" {
		parts = append(parts, d)
	}
	if bt := strings.TrimSpace(lm.GetButtonText()); bt != "" {
		parts = append(parts, "[Menu: "+bt+"]")
	}
	var rows []string
	for _, sec := range lm.GetSections() {
		if sec == nil {
			continue
		}
		for _, r := range sec.GetRows() {
			if r == nil {
				continue
			}
			lbl := firstNonEmpty(r.GetTitle(), r.GetDescription(), r.GetRowID())
			if lbl == "" {
				continue
			}
			if id := strings.TrimSpace(r.GetRowID()); id != "" && id != lbl {
				rows = append(rows, fmt.Sprintf("[Row: %s (id:%s)]", lbl, id))
			} else {
				rows = append(rows, fmt.Sprintf("[Row: %s]", lbl))
			}
			if len(rows) >= 12 {
				break
			}
		}
		if len(rows) >= 12 {
			break
		}
	}
	if len(rows) > 0 {
		parts = append(parts, strings.Join(rows, " "))
	}
	if ft := strings.TrimSpace(lm.GetFooterText()); ft != "" {
		parts = append(parts, ft)
	}
	body = firstNonEmpty(strings.Join(parts, " | "), "[List message]")
	return "template", body, "", "", "", replyTo, mediaMeta{}, true
}
