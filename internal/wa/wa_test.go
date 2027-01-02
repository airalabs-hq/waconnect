package wa

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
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

func TestRichMessageHelpers(t *testing.T) {
	// 1. vCard build & phone extraction
	vc, digits, err := buildVCard("Ananya Rao", "+91 98765-43210", "AiRA Labs")
	if err != nil || digits != "919876543210" || !strings.Contains(vc, "waid=919876543210") || !strings.Contains(vc, "ORG:AiRA Labs;") {
		t.Fatalf("unexpected vCard: digits=%q err=%v\n%s", digits, err, vc)
	}
	if gotPhone := extractVCardPhone(vc); gotPhone != "+919876543210" {
		t.Fatalf("extractVCardPhone got %q, want +919876543210", gotPhone)
	}
	ctType, ctBody, _, _, _, _, _, skip := extractContent(&waE2E.Message{
		ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Ananya Rao"), Vcard: proto.String(vc)},
	})
	if skip || ctType != "contact" || ctBody != "[Contact: Ananya Rao (+919876543210)]" {
		t.Fatalf("unexpected contact extract: type=%q body=%q skip=%v", ctType, ctBody, skip)
	}

	// 2. View-once wrapping & extraction (image -> ViewOnceMessageV2, voice_note -> ViewOnceMessageV2Extension)
	up := whatsmeow.UploadResponse{URL: "https://cdn.example/x", DirectPath: "/v/x", MediaKey: []byte{1}, FileLength: 100}
	voImg := buildMediaE2EMessage("image", "image/jpeg", "secret.jpg", "Look once", up, nil, true)
	if voImg.GetViewOnceMessageV2().GetMessage().GetImageMessage().GetViewOnce() != true {
		t.Fatalf("expected ViewOnceMessageV2 wrapping ImageMessage(ViewOnce=true)")
	}
	mt, body, capTxt, _, _, _, _, skip := extractContent(voImg)
	if skip || mt != "image" || body != "[view-once image]" || capTxt != "Look once" {
		t.Fatalf("unexpected view-once image extract: type=%q body=%q cap=%q", mt, body, capTxt)
	}

	voVoice := buildMediaE2EMessage("voice_note", "audio/ogg", "note.ogg", "", up, nil, true)
	if voVoice.GetViewOnceMessageV2Extension().GetMessage().GetAudioMessage().GetViewOnce() != true {
		t.Fatalf("expected ViewOnceMessageV2Extension wrapping AudioMessage(ViewOnce=true)")
	}
	mt, body, _, _, _, _, _, skip = extractContent(voVoice)
	if skip || mt != "voice_note" || !strings.HasPrefix(body, "[view-once voice_note") {
		t.Fatalf("unexpected view-once voice extract: type=%q body=%q", mt, body)
	}

	// 3. Sticker E2E message build & extraction
	stMsg := buildMediaE2EMessage("sticker", "image/webp", "wave.webp", "", up, nil, false)
	if stMsg.GetStickerMessage().GetMimetype() != "image/webp" {
		t.Fatalf("expected StickerMessage with image/webp")
	}
	var mimeType string
	mt, body, _, mimeType, _, _, _, skip = extractContent(stMsg)
	if skip || mt != "sticker" || body != "[Sticker]" || mimeType != "image/webp" {
		t.Fatalf("unexpected sticker extract: type=%q body=%q mime=%q", mt, body, mimeType)
	}

	// 4. Stored location parser for forwarding
	name, lat, lon, ok := parseStoredLocation("[Location: Bengaluru Office (12.97160, 77.59460)]")
	if !ok || name != "Bengaluru Office" || lat < 12.97 || lon < 77.59 {
		t.Fatalf("parseStoredLocation failed: ok=%v name=%q lat=%f lon=%f", ok, name, lat, lon)
	}

	// 5. Poll option matching & SHA-256 vote hash decoding
	matched, err := matchPollOptions([]string{"Pizza", "Sushi", "Tacos"}, []string{"pizza"}, 1)
	if err != nil || len(matched) != 1 || matched[0] != "Pizza" {
		t.Fatalf("expected case-insensitive match to 'Pizza', got %v err=%v", matched, err)
	}
	if _, err := matchPollOptions([]string{"Pizza", "Sushi"}, []string{"Pizza", "Sushi"}, 1); err == nil {
		t.Fatalf("expected maxChoices=1 validation error")
	}
	if _, err := matchPollOptions([]string{"Pizza", "Sushi"}, []string{"Burger"}, 1); err == nil {
		t.Fatalf("expected invalid option error")
	}
	h := sha256.Sum256([]byte("Sushi"))
	decoded := resolvePollVoteHashes(&db.Poll{Options: []string{"Pizza", "Sushi"}}, [][]byte{h[:]})
	if len(decoded) != 1 || decoded[0] != "Sushi" {
		t.Fatalf("expected decoded hash 'Sushi', got %v", decoded)
	}
}

func TestInviteCodeAndCallEventLifecycle(t *testing.T) {
	// 1. Invite link extraction
	cases := map[string]string{
		"https://chat.whatsapp.com/AbCdEf123456":             "AbCdEf123456",
		"https://chat.whatsapp.com/AbCdEf123456/?mode=ac_t":  "AbCdEf123456",
		"chat.whatsapp.com/XYZ999/":                          "XYZ999",
		"RAWCODE77":                                          "RAWCODE77",
	}
	for in, want := range cases {
		if got := extractInviteCode(in); got != want {
			t.Fatalf("extractInviteCode(%q) = %q, want %q", in, got, want)
		}
	}

	// 2. Incoming video call offer -> active tracking -> missed terminate update
	database, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	peer := types.NewJID("919876543210", types.DefaultUserServer)
	mgr := NewManager(filepath.Join(t.TempDir(), "session.db"), database, nil)

	mgr.handleCallOffer(ctx, &events.CallOffer{
		BasicCallMeta: types.BasicCallMeta{
			From: peer, CallCreator: peer, CallID: "CALL_100", Timestamp: time.Unix(1700000100, 0),
		},
		Data: &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "video"}}},
	})
	ac, ok := mgr.lookupActiveCall(peer.String(), "")
	if !ok || ac.CallID != "CALL_100" || ac.Media != "video" {
		t.Fatalf("expected active video call CALL_100, got ok=%v ac=%+v", ok, ac)
	}
	gotMsg, err := database.GetMessage(ctx, peer.String(), "call_CALL_100")
	if err != nil || gotMsg == nil || gotMsg.MsgType != "call" || !strings.Contains(gotMsg.Body, "Incoming video call") {
		t.Fatalf("unexpected logged call offer: %+v err=%v", gotMsg, err)
	}

	mgr.handleCallTerminate(ctx, &events.CallTerminate{
		BasicCallMeta: types.BasicCallMeta{
			From: peer, CallCreator: peer, CallID: "CALL_100", Timestamp: time.Unix(1700000130, 0),
		},
		Reason: "timeout",
	})
	if _, stillActive := mgr.lookupActiveCall(peer.String(), "CALL_100"); stillActive {
		t.Fatalf("expected CALL_100 removed from activeCalls after terminate")
	}
	gotEnded, _ := database.GetMessage(ctx, peer.String(), "call_CALL_100")
	if gotEnded == nil || !strings.Contains(gotEnded.Body, "Missed video call") {
		t.Fatalf("expected Missed video call after timeout, got %+v", gotEnded)
	}

	// 3. Incoming Status update lands in statuses table, not regular messages table
	stEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: types.StatusBroadcastJID, Sender: peer},
			ID:            "ST_1",
			PushName:      "Rahul",
			Timestamp:     time.Unix(1700000200, 0),
		},
		Message: &waE2E.Message{Conversation: proto.String("Coffee at Blue Tokai")},
	}
	if !mgr.handleStatusEvent(ctx, stEvt) {
		t.Fatal("expected status event to be handled")
	}
	statuses, err := database.ListStatuses(ctx, "", 1700000000, 10)
	if err != nil || len(statuses) != 1 || statuses[0].Body != "Coffee at Blue Tokai" {
		t.Fatalf("unexpected statuses: %+v err=%v", statuses, err)
	}
}

func TestPrivacySettingsAndPhotoConversion(t *testing.T) {
	// 1. Privacy setting normalization & validation
	st, sv, err := ParsePrivacySetting("last_seen", "contacts")
	if err != nil || st != types.PrivacySettingTypeLastSeen || sv != types.PrivacySettingContacts {
		t.Fatalf("ParsePrivacySetting(last_seen, contacts) = (%q,%q,%v)", st, sv, err)
	}
	st, sv, err = ParsePrivacySetting("read_receipts", "nobody")
	if err != nil || st != types.PrivacySettingTypeReadReceipts || sv != types.PrivacySettingNone {
		t.Fatalf("ParsePrivacySetting(read_receipts, nobody) = (%q,%q,%v)", st, sv, err)
	}
	st, sv, err = ParsePrivacySetting("online", "match_last_seen")
	if err != nil || st != types.PrivacySettingTypeOnline || sv != types.PrivacySettingMatchLastSeen {
		t.Fatalf("ParsePrivacySetting(online, match_last_seen) = (%q,%q,%v)", st, sv, err)
	}
	if _, _, err := ParsePrivacySetting("read_receipts", "contacts"); err == nil {
		t.Fatal("expected invalid value error for read_receipts=contacts")
	}
	if _, _, err := ParsePrivacySetting("unknown_field", "all"); err == nil {
		t.Fatal("expected unknown privacy setting error")
	}
	formatted := FormatPrivacySettings(types.PrivacySettings{
		LastSeen: types.PrivacySettingContacts, Online: types.PrivacySettingMatchLastSeen,
		ReadReceipts: types.PrivacySettingNone, CallAdd: types.PrivacySettingKnown,
	})
	if !strings.Contains(formatted, "last_seen: contacts") || !strings.Contains(formatted, "call_add: known") {
		t.Fatalf("unexpected formatted privacy settings: %s", formatted)
	}

	// 2. PNG -> JPEG transparent avatar conversion via stdlib
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	img.Set(4, 4, color.RGBA{R: 20, G: 22, B: 26, A: 255})
	var pngBuf bytes.Buffer
	if err := png.Encode(&pngBuf, img); err != nil {
		t.Fatal(err)
	}
	pngPath := filepath.Join(t.TempDir(), "avatar.png")
	if err := os.WriteFile(pngPath, pngBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	jpgBytes, err := loadPhotoAsJPEG(pngPath)
	if err != nil {
		t.Fatalf("loadPhotoAsJPEG(png) failed: %v", err)
	}
	if len(jpgBytes) < 3 || jpgBytes[0] != 0xff || jpgBytes[1] != 0xd8 || jpgBytes[2] != 0xff {
		t.Fatalf("expected JPEG magic bytes, got %x", jpgBytes[:min(6, len(jpgBytes))])
	}
}

func TestBusinessTemplatesInteractiveAndClearChat(t *testing.T) {
	// 1. HydratedFourRowTemplate (typical Indian business promo with Stop promotions button + image header)
	tmplMsg := &waE2E.Message{
		TemplateMessage: &waE2E.TemplateMessage{
			HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
				Title: &waE2E.TemplateMessage_HydratedFourRowTemplate_ImageMessage{
					ImageMessage: &waE2E.ImageMessage{
						Mimetype: proto.String("image/jpeg"), DirectPath: proto.String("/v/promo.jpg"), MediaKey: []byte{1, 2},
					},
				},
				HydratedContentText: proto.String("Flat 50% off on your next Swiggy order!"),
				HydratedFooterText:  proto.String("Reply Stop to opt out"),
				HydratedButtons: []*waE2E.HydratedTemplateButton{
					{HydratedButton: &waE2E.HydratedTemplateButton_QuickReplyButton{
						QuickReplyButton: &waE2E.HydratedTemplateButton_HydratedQuickReplyButton{
							DisplayText: proto.String("Stop promotions"), ID: proto.String("opt_out_1"),
						},
					}},
					{HydratedButton: &waE2E.HydratedTemplateButton_UrlButton{
						UrlButton: &waE2E.HydratedTemplateButton_HydratedURLButton{
							DisplayText: proto.String("Order Now"), URL: proto.String("https://swiggy.com"),
						},
					}},
				},
			},
		},
	}
	mt, body, _, mimeType, _, _, mm, skip := extractContent(tmplMsg)
	if skip || mt != "template" || mimeType != "image/jpeg" || mm.directPath != "/v/promo.jpg" {
		t.Fatalf("unexpected template extract: skip=%v mt=%q mime=%q mm=%+v body=%q", skip, mt, mimeType, mm, body)
	}
	if !strings.Contains(body, "Flat 50% off") || !strings.Contains(body, "[Button: Stop promotions (id:opt_out_1)]") || !strings.Contains(body, "[Link: Order Now -> https://swiggy.com]") {
		t.Fatalf("template body missing expected parts: %q", body)
	}

	// 2. InteractiveMessage with NativeFlow JSON buttons + CarouselMessage cards
	interMsg := &waE2E.Message{
		DeviceSentMessage: &waE2E.DeviceSentMessage{
			Message: &waE2E.Message{
				InteractiveMessage: &waE2E.InteractiveMessage{
					Header: &waE2E.InteractiveMessage_Header{Title: proto.String("Weekend Deals")},
					Body:   &waE2E.InteractiveMessage_Body{Text: proto.String("Pick an option")},
					InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{
						NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
							Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{{
								Name:             proto.String("quick_reply"),
								ButtonParamsJSON: proto.String(`{"display_text":"Unsubscribe","id":"unsub_42"}`),
							}},
						},
					},
				},
			},
		},
	}
	mt, body, _, _, _, _, _, skip = extractContent(interMsg)
	if skip || mt != "template" || !strings.Contains(body, "Weekend Deals") || !strings.Contains(body, "[Button: Unsubscribe (id:unsub_42)]") {
		t.Fatalf("unexpected interactive extract: skip=%v mt=%q body=%q", skip, mt, body)
	}

	// 3. ListMessage + ButtonsMessage + LiveLocation + EventMessage + ButtonReply
	listMsg := &waE2E.Message{
		ListMessage: &waE2E.ListMessage{
			Title: proto.String("Support Menu"), ButtonText: proto.String("Choose"),
			Sections: []*waE2E.ListMessage_Section{{
				Title: proto.String("Help"),
				Rows:  []*waE2E.ListMessage_Row{{Title: proto.String("Track Order"), RowID: proto.String("row_track")}},
			}},
		},
	}
	mt, body, _, _, _, _, _, skip = extractContent(listMsg)
	if skip || mt != "template" || !strings.Contains(body, "[Row: Track Order (id:row_track)]") {
		t.Fatalf("unexpected list extract: skip=%v mt=%q body=%q", skip, mt, body)
	}

	evMsg := &waE2E.Message{EventMessage: &waE2E.EventMessage{Name: proto.String("Design Sync"), StartTime: proto.Int64(1796800000)}}
	mt, body, _, _, _, _, _, skip = extractContent(evMsg)
	if skip || mt != "event" || !strings.Contains(body, "Design Sync") {
		t.Fatalf("unexpected event extract: skip=%v mt=%q body=%q", skip, mt, body)
	}

	// 4. buildClearChatPatch & normalizeMuteEnd
	target := types.NewJID("919876543210", types.DefaultUserServer)
	patch := buildClearChatPatch(target, time.Unix(1700000000, 0), &waCommon.MessageKey{ID: proto.String("m1")}, true)
	if len(patch.Mutations) != 1 || patch.Mutations[0].Index[0] != appstate.IndexClearChat || patch.Mutations[0].Index[3] != "1" {
		t.Fatalf("unexpected clear chat patch: %+v", patch)
	}
	if normalizeMuteEnd(1700000000000) != 1700000000 || normalizeMuteEnd(-1) != -1 || normalizeMuteEnd(0) != 0 {
		t.Fatal("normalizeMuteEnd mismatch")
	}
}

func TestV10ReactionsEventRSVPDeleteForMeAndAppStateHandlers(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	mgr := &Manager{db: d}

	chatJID := types.NewJID("919876543210", types.DefaultUserServer)
	senderJID := types.NewJID("919111222333", types.DefaultUserServer)
	now := time.Now()
	_ = d.UpsertMessage(ctx, db.Message{
		ChatJID: chatJID.String(), ID: "msg_1", SenderJID: chatJID.String(), SenderName: "Alice",
		Timestamp: now.Unix() - 60, MsgType: "text", Body: "Lunch at 1?",
	})

	// 1. Incoming reaction + removal via applyReactionEvent
	rxEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chatJID, Sender: senderJID},
			PushName:      "Bob", Timestamp: now,
		},
		Message: &waE2E.Message{
			ReactionMessage: &waE2E.ReactionMessage{
				Key:               &waCommon.MessageKey{ID: proto.String("msg_1")},
				Text:              proto.String("🔥"),
				SenderTimestampMS: proto.Int64(now.UnixMilli()),
			},
		},
	}
	if !mgr.applyReactionEvent(ctx, rxEvt, nil) {
		t.Fatal("expected applyReactionEvent to handle ReactionMessage")
	}
	tallies := d.ReactionsForMessages(ctx, chatJID.String(), []string{"msg_1"})
	if len(tallies["msg_1"]) != 1 || tallies["msg_1"][0].Emoji != "🔥" {
		t.Fatalf("expected 🔥 tally, got %+v", tallies)
	}
	rxEvt.Message.ReactionMessage.Text = proto.String("")
	mgr.applyReactionEvent(ctx, rxEvt, nil)
	if tallies = d.ReactionsForMessages(ctx, chatJID.String(), []string{"msg_1"}); len(tallies["msg_1"]) != 0 {
		t.Fatalf("expected reaction removed on empty emoji, got %+v", tallies)
	}

	// 2. ParseEventRSVP + HKDF-SHA256 / AES-256-GCM Event RSVP encryption round-trip
	rsvpEnum, norm, err := ParseEventRSVP("Going")
	if err != nil || rsvpEnum != waE2E.EventResponseMessage_GOING || norm != "going" {
		t.Fatalf("ParseEventRSVP(Going) failed: %v %s %v", rsvpEnum, norm, err)
	}
	if _, _, err := ParseEventRSVP("nope_bad"); err == nil {
		t.Fatal("expected error for invalid event RSVP")
	}
	secret := bytes.Repeat([]byte{0x42}, 32)
	plain, _ := proto.Marshal(&waE2E.EventResponseMessage{Response: rsvpEnum.Enum(), TimestampMS: proto.Int64(now.UnixMilli())})
	ct, iv, err := encryptEventResponseSecret(senderJID, "ev_99", chatJID, secret, plain)
	if err != nil || len(iv) != 12 || len(ct) == 0 {
		t.Fatalf("encryptEventResponseSecret failed: err=%v len(iv)=%d len(ct)=%d", err, len(iv), len(ct))
	}
	useCase := "ev_99" + chatJID.String() + senderJID.String() + string(whatsmeow.EncSecretEventResponse)
	key, _ := hkdf.Key(sha256.New, secret, nil, useCase, 32)
	blk, _ := aes.NewCipher(key)
	gcm, _ := cipher.NewGCM(blk)
	aad := fmt.Appendf(nil, "%s\x00%s", "ev_99", senderJID.String())
	dec, err := gcm.Open(nil, iv, ct, aad)
	if err != nil || !bytes.Equal(dec, plain) {
		t.Fatalf("event RSVP GCM decrypt mismatch: err=%v", err)
	}

	// 3. buildDeleteForMePatch, parseDisappearingTimer, parseLabelColor
	grpJID := types.NewJID("12036300001", types.GroupServer)
	dfm := buildDeleteForMePatch(grpJID, senderJID, "m_del", false, now.Unix(), true)
	if len(dfm.Mutations) != 1 || dfm.Mutations[0].Index[0] != appstate.IndexDeleteMessageForMe ||
		dfm.Mutations[0].Index[3] != "0" || dfm.Mutations[0].Index[4] != senderJID.String() ||
		!dfm.Mutations[0].Value.GetDeleteMessageForMeAction().GetDeleteMedia() {
		t.Fatalf("unexpected DeleteForMe patch: %+v", dfm)
	}
	if dur, err := parseDisappearingTimer("7d"); err != nil || dur != 7*24*time.Hour {
		t.Fatalf("parseDisappearingTimer(7d) failed: %v %v", dur, err)
	}
	if _, err := parseDisappearingTimer("2h"); err == nil {
		t.Fatal("expected error for unsupported disappearing timer 2h")
	}
	if parseLabelColor("12") != 12 || parseLabelColor("99") != 0 {
		t.Fatal("parseLabelColor mismatch")
	}

	// 4. AppState event handlers: MarkChatAsRead, DeleteForMe, BusinessName, LabelEdit, LabelAssociationChat
	mgr.handleEvent(&events.MarkChatAsRead{JID: chatJID, Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(false)}})
	if ch, _ := d.GetChat(ctx, chatJID.String()); ch == nil || ch.UnreadCount != 1 {
		t.Fatalf("expected UnreadCount=1 after MarkChatAsRead(false), got %+v", ch)
	}
	mgr.handleEvent(&events.MarkChatAsRead{JID: chatJID, Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(true)}})
	if ch, _ := d.GetChat(ctx, chatJID.String()); ch == nil || ch.UnreadCount != 0 {
		t.Fatalf("expected UnreadCount=0 after MarkChatAsRead(true), got %+v", ch)
	}
	mgr.handleEvent(&events.BusinessName{JID: chatJID, NewBusinessName: "Acme Corp"})
	if cts, _ := d.ResolveContact(ctx, "Acme Corp", 5); len(cts) != 1 {
		t.Fatalf("expected BusinessName synced to contacts, got %+v", cts)
	}
	mgr.handleEvent(&events.LabelEdit{LabelID: "7", Action: &waSyncAction.LabelEditAction{Name: proto.String("Urgent"), Color: proto.Int32(2)}})
	mgr.handleEvent(&events.LabelAssociationChat{LabelID: "7", JID: chatJID, Action: &waSyncAction.LabelAssociationAction{Labeled: proto.Bool(true)}})
	if lbls, _ := d.ListLabels(ctx); len(lbls) != 1 || lbls[0].ChatCount != 1 {
		t.Fatalf("expected synced label with 1 chat, got %+v", lbls)
	}
	mgr.handleEvent(&events.DeleteForMe{ChatJID: chatJID, MessageID: "msg_1"})
	if m, _ := d.GetMessage(ctx, chatJID.String(), "msg_1"); m == nil || m.MsgType != "deleted" || m.Body != "[deleted for me]" || m.OriginalBody != "Lunch at 1?" {
		t.Fatalf("expected msg_1 preserved as [deleted for me] with OriginalBody='Lunch at 1?', got %+v", m)
	}
}

func TestSafeReadUploadFileBlocksSecretsAndAllowsSafeMedia(t *testing.T) {
	rootDir := t.TempDir()
	workDir := filepath.Join(rootDir, "profiles", "work")
	personalDir := filepath.Join(rootDir, "profiles", "personal")
	_ = os.MkdirAll(workDir, 0o700)
	_ = os.MkdirAll(personalDir, 0o700)

	dbFile := filepath.Join(workDir, "waconnect.db")
	sessFile := filepath.Join(workDir, "whatsapp_session.db")
	sessWal := filepath.Join(workDir, "whatsapp_session.db-wal")
	daemonJSON := filepath.Join(workDir, "daemon.json")
	tokFile := filepath.Join(workDir, "tokens.json")
	rootSess := filepath.Join(rootDir, "whatsapp_session.db")
	siblingDB := filepath.Join(personalDir, "waconnect.db")
	siblingTok := filepath.Join(personalDir, "tokens.json")

	dlDir := filepath.Join(workDir, "downloads")
	recDir := filepath.Join(workDir, "recordings")
	_ = os.MkdirAll(dlDir, 0o700)
	_ = os.MkdirAll(recDir, 0o700)
	dlFile := filepath.Join(dlDir, "photo.jpg")
	recFile := filepath.Join(recDir, "call.wav")

	for _, f := range []string{dbFile, sessFile, sessWal, daemonJSON, tokFile, rootSess, siblingDB, siblingTok} {
		_ = os.WriteFile(f, []byte("secret"), 0o600)
	}
	_ = os.WriteFile(dlFile, []byte("jpeg-bytes"), 0o600)
	_ = os.WriteFile(recFile, []byte("wav-bytes"), 0o600)

	// Symlink outside dataDir pointing to whatsapp_session.db must also be blocked!
	extDir := t.TempDir()
	symLink := filepath.Join(extDir, "innocent.jpg")
	_ = os.Symlink(sessFile, symLink)

	// Fake .ssh dir must be blocked.
	sshDir := filepath.Join(extDir, ".ssh")
	_ = os.MkdirAll(sshDir, 0o700)
	sshKey := filepath.Join(sshDir, "id_ed25519")
	_ = os.WriteFile(sshKey, []byte("private-key"), 0o600)

	for _, blocked := range []string{dbFile, sessFile, sessWal, daemonJSON, tokFile, rootSess, siblingDB, siblingTok, symLink, sshKey} {
		if _, _, err := SafeReadUploadFile(blocked, workDir, 1024); err == nil {
			t.Fatalf("expected SafeReadUploadFile to block %q, but it succeeded", blocked)
		}
		if _, err := SafeValidateUploadPath(blocked, workDir, 1024); err == nil {
			t.Fatalf("expected SafeValidateUploadPath to block %q, but it succeeded", blocked)
		}
	}
	// Allowed files in downloads/ and recordings/ succeed.
	got, _, err := SafeReadUploadFile(dlFile, workDir, 1024)
	if err != nil || string(got) != "jpeg-bytes" {
		t.Fatalf("expected downloads/photo.jpg allowed, got err=%v data=%q", err, string(got))
	}
	if rp, err := SafeValidateUploadPath(recFile, workDir, 1024); err != nil || rp == "" {
		t.Fatalf("expected recordings/call.wav allowed via SafeValidateUploadPath, got rp=%q err=%v", rp, err)
	}
	// Exceeding maxBytes is blocked.
	if _, _, err := SafeReadUploadFile(dlFile, workDir, 4); err == nil {
		t.Fatal("expected size limit error")
	}
	if _, err := SafeValidateUploadPath(recFile, workDir, 4); err == nil {
		t.Fatal("expected size limit error on SafeValidateUploadPath")
	}
}

func TestV20ParityParsersPinKeepEventCryptoAndPatches(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewManager(":memory:", d, nil)

	// 1. CommentMessage & GroupInviteMessage parsing.
	mt, body, _, _, _, r2, _, skip := extractContent(&waE2E.Message{
		CommentMessage: &waE2E.CommentMessage{
			TargetMessageKey: &waCommon.MessageKey{ID: proto.String("parent_msg_1")},
			Message:          &waE2E.Message{Conversation: proto.String("Great point!")},
		},
	})
	if skip || mt != "text" || body != "[Comment] Great point!" || r2 != "parent_msg_1" {
		t.Fatalf("unexpected CommentMessage parse: mt=%q body=%q r2=%q skip=%v", mt, body, r2, skip)
	}

	mt, body, _, _, _, _, _, skip = extractContent(&waE2E.Message{
		GroupInviteMessage: &waE2E.GroupInviteMessage{
			GroupJID:   proto.String("120363000111@g.us"),
			GroupName:  proto.String("Founders Club"),
			InviteCode: proto.String("ABC123XYZ"),
			Caption:    proto.String("Join us!"),
		},
	})
	if skip || mt != "text" || !strings.Contains(body, "Founders Club") || !strings.Contains(body, "code:ABC123XYZ") {
		t.Fatalf("unexpected GroupInviteMessage parse: mt=%q body=%q skip=%v", mt, body, skip)
	}

	// 2. PinInChatMessage & KeepInChatMessage event persistence.
	chatJID := types.NewJID("919988776655", types.DefaultUserServer)
	now := time.Now()
	_ = d.UpsertMessage(ctx, db.Message{
		ChatJID: chatJID.String(), ID: "m_pin", SenderJID: chatJID.String(), Timestamp: now.Unix(), MsgType: "text", Body: "Important",
	})
	pinEvt := &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: chatJID}, Timestamp: now},
		Message: &waE2E.Message{
			MessageContextInfo: &waE2E.MessageContextInfo{MessageAddOnDurationInSecs: proto.Uint32(86400)},
			PinInChatMessage: &waE2E.PinInChatMessage{
				Key:               &waCommon.MessageKey{ID: proto.String("m_pin")},
				Type:              waE2E.PinInChatMessage_PIN_FOR_ALL.Enum(),
				SenderTimestampMS: proto.Int64(now.UnixMilli()),
			},
		},
	}
	if !mgr.applyPinEvent(ctx, pinEvt, nil) {
		t.Fatal("expected applyPinEvent to handle PinInChatMessage")
	}
	if m, _ := d.GetMessage(ctx, chatJID.String(), "m_pin"); m == nil || m.PinnedUntil <= now.Unix() {
		t.Fatalf("expected pinned_until > now, got %+v", m)
	}
	keepEvt := &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: chatJID}, Timestamp: now},
		Message: &waE2E.Message{
			KeepInChatMessage: &waE2E.KeepInChatMessage{
				Key:      &waCommon.MessageKey{ID: proto.String("m_pin")},
				KeepType: waE2E.KeepType_KEEP_FOR_ALL.Enum(),
			},
		},
	}
	if !mgr.applyKeepEvent(ctx, keepEvt, nil) {
		t.Fatal("expected applyKeepEvent to handle KeepInChatMessage")
	}
	if m, _ := d.GetMessage(ctx, chatJID.String(), "m_pin"); m == nil || !m.Kept {
		t.Fatalf("expected Kept=true, got %+v", m)
	}

	// 3. Event RSVP encrypt/decrypt roundtrip.
	secret := make([]byte, 32)
	for i := range secret {
		secret[i] = byte(i + 1)
	}
	sender := types.NewJID("919900001111", types.DefaultUserServer)
	creator := types.NewJID("919900002222", types.DefaultUserServer)
	plain, _ := proto.Marshal(&waE2E.EventResponseMessage{
		Response:    waE2E.EventResponseMessage_GOING.Enum(),
		TimestampMS: proto.Int64(now.UnixMilli()),
	})
	ct, iv, err := encryptEventResponseSecret(sender, "ev_99", creator, secret, plain)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := decryptEventResponseSecret(sender, "ev_99", creator, secret, iv, ct)
	if err != nil {
		t.Fatalf("decryptEventResponseSecret failed: %v", err)
	}
	var got waE2E.EventResponseMessage
	if err := proto.Unmarshal(dec, &got); err != nil || got.GetResponse() != waE2E.EventResponseMessage_GOING {
		t.Fatalf("roundtrip mismatch: %+v err=%v", &got, err)
	}

	// 4. Pin duration, stored contact parser, and appstate patches.
	if secs, lbl, err := parsePinDuration("30d"); err != nil || secs != 30*24*3600 || lbl != "30d" {
		t.Fatalf("parsePinDuration(30d) failed: %d %q %v", secs, lbl, err)
	}
	if _, _, err := parsePinDuration("99d"); err == nil {
		t.Fatal("expected invalid pin duration error")
	}
	if n, p, ok := parseStoredContact("[Contact: Priya Sharma (+919876543210)]"); !ok || n != "Priya Sharma" || p != "919876543210" {
		t.Fatalf("parseStoredContact failed: %q %q %v", n, p, ok)
	}
	if p := buildContactSavePatch(chatJID, "Priya Sharma", ""); len(p.Mutations) != 1 || p.Mutations[0].Value.GetContactAction().GetFirstName() != "Priya" {
		t.Fatalf("unexpected contact save patch: %+v", p)
	}
	if p := buildUserStatusMutePatch(chatJID, true); len(p.Mutations) != 1 || !p.Mutations[0].Value.GetUserStatusMuteAction().GetMuted() {
		t.Fatalf("unexpected user status mute patch: %+v", p)
	}
	if p := buildLockChatPatch(chatJID, true); len(p.Mutations) != 1 || !p.Mutations[0].Value.GetLockChatAction().GetLocked() {
		t.Fatalf("unexpected lock chat patch: %+v", p)
	}

	// 5. Contact appstate deletion event with empty names removes contact locally.
	_ = d.UpsertContact(ctx, db.Contact{JID: chatJID.String(), Phone: "919988776655", FullName: "Temp Contact"})
	if len(d.ListContacts(ctx, "Temp", 10)) != 1 {
		t.Fatal("expected Temp Contact present before delete event")
	}
	mgr.handleEvent(&events.Contact{JID: chatJID, Action: &waSyncAction.ContactAction{FullName: proto.String(""), FirstName: proto.String("")}})
	if len(d.ListContacts(ctx, "Temp", 10)) != 0 {
		t.Fatal("expected Temp Contact deleted on empty ContactAction")
	}
}

func TestDevicePropsIdentity(t *testing.T) {
	t.Cleanup(func() {
		ConfigureDeviceProps("", "")
	})

	// 0. Package init already replaced whatsmeow's default "whatsmeow" label.
	if os.Getenv("WACONNECT_DEVICE_NAME") == "" && store.DeviceProps.GetOs() != DefaultDeviceName {
		t.Fatalf("expected package init to set store.DeviceProps.Os=%q, got %q", DefaultDeviceName, store.DeviceProps.GetOs())
	}

	// 1. Default configuration sets Linked Devices name to "waconnect" (not "whatsmeow").
	t.Setenv("WACONNECT_DEVICE_NAME", "")
	t.Setenv("WACONNECT_DEVICE_PLATFORM", "")
	name, plat := ConfigureDeviceProps("", "")
	if name != DefaultDeviceName || store.DeviceProps.GetOs() != "waconnect" {
		t.Fatalf("expected default Os=%q, got name=%q store=%q", DefaultDeviceName, name, store.DeviceProps.GetOs())
	}
	if plat != waCompanionReg.DeviceProps_UNKNOWN || store.DeviceProps.GetPlatformType() != waCompanionReg.DeviceProps_UNKNOWN {
		t.Fatalf("expected default PlatformType=UNKNOWN, got plat=%v store=%v", plat, store.DeviceProps.GetPlatformType())
	}

	// 2. Unpaired registration payload encodes DeviceProps.Os="waconnect"; paired login payload omits DevicePairingData.
	ik := keys.NewKeyPair()
	spk := ik.CreateSignedPreKey(1)
	unpaired := &store.Device{
		RegistrationID: 42,
		IdentityKey:    ik,
		SignedPreKey:   spk,
	}
	regPayload := unpaired.GetClientPayload()
	var decoded waCompanionReg.DeviceProps
	if err := proto.Unmarshal(regPayload.GetDevicePairingData().GetDeviceProps(), &decoded); err != nil {
		t.Fatalf("unmarshal registration DeviceProps: %v", err)
	}
	if decoded.GetOs() != "waconnect" || decoded.GetPlatformType() != waCompanionReg.DeviceProps_UNKNOWN {
		t.Fatalf("unexpected registration DeviceProps: os=%q platform=%v", decoded.GetOs(), decoded.GetPlatformType())
	}

	pairedJID := types.NewJID("919876543210", types.DefaultUserServer)
	pairedJID.Device = 12
	paired := &store.Device{ID: &pairedJID}
	loginPayload := paired.GetClientPayload()
	if loginPayload.GetDevicePairingData() != nil {
		t.Fatalf("expected already-paired login payload to omit DevicePairingData")
	}

	// 3. Env var overrides, explicit flag precedence, sanitization, and invalid platform fallback.
	t.Setenv("WACONNECT_DEVICE_NAME", "  waconnect-lab\n\t ")
	t.Setenv("WACONNECT_DEVICE_PLATFORM", "desktop")
	name, plat = ConfigureDeviceProps("", "")
	if name != "waconnect-lab" || plat != waCompanionReg.DeviceProps_DESKTOP {
		t.Fatalf("env override mismatch: name=%q plat=%v", name, plat)
	}

	name, plat = ConfigureDeviceProps("custom-explicit", "chrome")
	if name != "custom-explicit" || plat != waCompanionReg.DeviceProps_CHROME {
		t.Fatalf("explicit override mismatch: name=%q plat=%v", name, plat)
	}

	name, plat = ConfigureDeviceProps("   \n\t ", "not_a_real_platform")
	if name != "waconnect-lab" || plat != waCompanionReg.DeviceProps_UNKNOWN {
		t.Fatalf("expected fallback to env name and UNKNOWN platform, got name=%q plat=%v", name, plat)
	}

	longName := strings.Repeat("a", 100)
	if got := ResolveDeviceName(longName); len(got) != maxDeviceNameRunes {
		t.Fatalf("expected truncated name length %d, got %d", maxDeviceNameRunes, len(got))
	}

	// 4. Manager.SetDeviceIdentity applies cleanly and leaves BaseClientPayload.UserAgent intact.
	mgr := NewManager(filepath.Join(t.TempDir(), "session.db"), nil, nil)
	mgr.SetDeviceIdentity("waconnect-work", "firefox")
	if store.DeviceProps.GetOs() != "waconnect-work" || store.DeviceProps.GetPlatformType() != waCompanionReg.DeviceProps_FIREFOX {
		t.Fatalf("SetDeviceIdentity did not update store.DeviceProps: os=%q plat=%v", store.DeviceProps.GetOs(), store.DeviceProps.GetPlatformType())
	}
	if store.BaseClientPayload.GetUserAgent().GetDevice() != "Desktop" {
		t.Fatalf("expected BaseClientPayload.UserAgent.Device untouched, got %q", store.BaseClientPayload.GetUserAgent().GetDevice())
	}
}
