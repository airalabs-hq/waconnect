package wa

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/util/jsontime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

func TestExtractHistoryCallLogsFixes(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	ownPN := types.NewJID("919900000000", types.DefaultUserServer)
	ownLID := types.NewJID("999000111222333", types.HiddenUserServer)
	mgr := NewManager("", appDB, nil)
	defer func() {
		mgr.mu.Lock()
		mgr.client = nil
		mgr.mu.Unlock()
		mgr.Close()
	}()
	mgr.mu.Lock()
	mgr.client = &whatsmeow.Client{Store: &store.Device{ID: &ownPN, LID: ownLID}}
	mgr.mu.Unlock()

	localLIDs := map[string]string{
		"123123123123123@lid": "919876543210@s.whatsapp.net",
		"456456456456456@lid": "919111222333@s.whatsapp.net",
	}

	recs := []*waSyncAction.CallLogRecord{
		// 1. Normal outgoing voice call with duration (ms timestamp).
		{
			CallID:       proto.String("c_norm"),
			StartTime:    proto.Int64(1700000100000),
			Duration:     proto.Int64(125),
			IsIncoming:   proto.Bool(false),
			IsVideo:      proto.Bool(false),
			CallResult:   waSyncAction.CallLogRecord_CONNECTED.Enum(),
			Participants: []*waSyncAction.CallLogRecord_ParticipantInfo{{UserJID: proto.String("123123123123123@lid")}},
		},
		// 2. Missed incoming video call.
		{
			CallID:         proto.String("c_miss"),
			StartTime:      proto.Int64(1700000200),
			IsIncoming:     proto.Bool(true),
			IsVideo:        proto.Bool(true),
			CallResult:     waSyncAction.CallLogRecord_MISSED.Enum(),
			CallCreatorJID: proto.String("919876543210@s.whatsapp.net"),
		},
		// 3. Incoming group call -> senderJID MUST be normalized creator, NOT group JID!
		{
			CallID:         proto.String("c_grp"),
			StartTime:      proto.Int64(1700000300),
			IsIncoming:     proto.Bool(true),
			IsVideo:        proto.Bool(false),
			GroupJID:       proto.String("120363000000000055@g.us"),
			CallCreatorJID: proto.String("456456456456456@lid"),
			CallResult:     waSyncAction.CallLogRecord_CONNECTED.Enum(),
			Duration:       proto.Int64(45),
		},
		// 4. Zero timestamp -> MUST be skipped (never stamped with time.Now()).
		{
			CallID:         proto.String("c_zero_ts"),
			StartTime:      proto.Int64(0),
			IsIncoming:     proto.Bool(true),
			CallCreatorJID: proto.String("919876543210@s.whatsapp.net"),
		},
		// 5. Self-chat 1:1 call (ownJID & ownLID) -> MUST be skipped!
		{
			CallID:         proto.String("c_self_pn"),
			StartTime:      proto.Int64(1700000400),
			IsIncoming:     proto.Bool(false),
			CallCreatorJID: proto.String(ownPN.String()),
		},
		{
			CallID:         proto.String("c_self_lid"),
			StartTime:      proto.Int64(1700000405),
			IsIncoming:     proto.Bool(false),
			CallCreatorJID: proto.String(ownLID.String()),
		},
	}

	got := mgr.extractHistoryCallLogs(ctx, recs, localLIDs)
	if len(got) != 3 {
		t.Fatalf("expected 3 valid call logs (skipping zero-ts and self-chat), got %d: %+v", len(got), got)
	}

	// Verify #1: normal outgoing voice call
	if got[0].ChatJID != "919876543210@s.whatsapp.net" || got[0].Timestamp != 1700000100 || !got[0].FromMe ||
		!strings.Contains(got[0].Body, "Outgoing voice call, 2m5s") {
		t.Fatalf("unexpected normal call log: %+v", got[0])
	}
	// Verify #2: missed incoming video call
	if got[1].ChatJID != "919876543210@s.whatsapp.net" || got[1].FromMe ||
		!strings.Contains(got[1].Body, "Missed video call") {
		t.Fatalf("unexpected missed video call log: %+v", got[1])
	}
	// Verify #3: incoming group call has creator as senderJID, NOT group JID
	if got[2].ChatJID != "120363000000000055@g.us" || got[2].SenderJID != "919111222333@s.whatsapp.net" || got[2].FromMe {
		t.Fatalf("expected group call senderJID=creator (not groupJID), got %+v", got[2])
	}
}

func TestIsAppStateDivergedAllErrorVariants(t *testing.T) {
	diverged := []error{
		appstate.ErrMismatchingLTHash,
		appstate.ErrMismatchingPatchMAC,
		appstate.ErrMismatchingContentMAC,
		appstate.ErrMismatchingIndexMAC,
		appstate.ErrMissingPreviousSetValueOperation,
		whatsmeow.ErrAppStateUpdate,
		fmt.Errorf("fetch failed: %w", appstate.ErrMismatchingPatchMAC),
		fmt.Errorf("%w: %w", whatsmeow.ErrAppStateUpdate, appstate.ErrMismatchingContentMAC),
		fmt.Errorf("sync conflict: %w", appstate.ErrMismatchingIndexMAC),
	}
	for _, err := range diverged {
		if !isAppStateDiverged(err) {
			t.Fatalf("expected isAppStateDiverged(%v) == true", err)
		}
	}
	notDiverged := []error{
		nil,
		errors.New("network timeout"),
		appstate.ErrKeyNotFound,
		context.DeadlineExceeded,
	}
	for _, err := range notDiverged {
		if isAppStateDiverged(err) {
			t.Fatalf("expected isAppStateDiverged(%v) == false", err)
		}
	}
}

func TestResyncAppStateCollectionCooldown(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager("", nil, nil)
	defer mgr.Close()

	runner := &fakeAppStateRunner{}
	if err := mgr.resyncAppStateCollection(ctx, runner, appstate.WAPatchRegularHigh, "test1"); err != nil {
		t.Fatalf("first resync failed: %v", err)
	}
	// Second immediate call for same collection is suppressed by 5m cooldown.
	if err := mgr.resyncAppStateCollection(ctx, runner, appstate.WAPatchRegularHigh, "test2"); err != nil {
		t.Fatalf("cooldown resync failed: %v", err)
	}
	// Different collection runs independently.
	if err := mgr.resyncAppStateCollection(ctx, runner, appstate.WAPatchCriticalBlock, "test3"); err != nil {
		t.Fatalf("other collection resync failed: %v", err)
	}
	if len(runner.fetchArgs) != 2 || runner.fetchArgs[0] != appstate.WAPatchRegularHigh || runner.fetchArgs[1] != appstate.WAPatchCriticalBlock {
		t.Fatalf("expected 2 cooldown-guarded fetches, got %v", runner.fetchArgs)
	}
}

func TestSetProxyURLValidation(t *testing.T) {
	mgr := NewManager("", nil, nil)
	defer mgr.Close()

	valid := []string{
		"",
		"http://127.0.0.1:8080",
		"https://proxy.example.com:8443",
		"socks5://127.0.0.1:1080",
		"socks5h://user:secret@proxy.example.com:1080",
	}
	for _, u := range valid {
		if err := mgr.SetProxyURL(u); err != nil {
			t.Fatalf("expected SetProxyURL(%q) to succeed, got %v", u, err)
		}
	}

	invalid := []string{
		"ftp://proxy.example.com:21",
		"ws://proxy.example.com:8080",
		"http://",
		"://bad-url",
		"not-a-url",
	}
	for _, u := range invalid {
		if err := mgr.SetProxyURL(u); err == nil {
			t.Fatalf("expected SetProxyURL(%q) to fail, but it succeeded", u)
		}
	}

	// Verify credential masking.
	masked := maskProxyURL("socks5h://alice:supersecret@proxy.example.com:1080")
	if strings.Contains(masked, "supersecret") || !strings.Contains(masked, "proxy.example.com:1080") {
		t.Fatalf("expected password masked, got %q", masked)
	}
}

func TestRichMessageParsingAuditFixes(t *testing.T) {
	// 1. ProductMessage preserves BOTH body and distinct description + URL + default image/jpeg MIME.
	prodMsg := &waE2E.Message{
		ProductMessage: &waE2E.ProductMessage{
			Body:   proto.String("Check out our summer drop"),
			Footer: proto.String("Free shipping"),
			Product: &waE2E.ProductMessage_ProductSnapshot{
				Title:           proto.String("Titanium Mug"),
				CurrencyCode:    proto.String("INR"),
				PriceAmount1000: proto.Int64(1499000),
				Description:     proto.String("Double-walled anodized titanium"),
				URL:             proto.String("https://shop.example/mug"),
				ProductImage: &waE2E.ImageMessage{
					DirectPath: proto.String("/v/prod.jpg"),
					MediaKey:   []byte{1, 2, 3},
				},
			},
		},
	}
	mt, body, _, mimeType, _, _, mm, skip := extractContent(prodMsg)
	if skip || mt != "template" || mimeType != "image/jpeg" || mm.directPath != "/v/prod.jpg" {
		t.Fatalf("unexpected ProductMessage parse: mt=%q mime=%q mm=%+v skip=%v", mt, mimeType, mm, skip)
	}
	for _, want := range []string{"Titanium Mug", "INR 1499.00", "Check out our summer drop", "Double-walled anodized titanium", "https://shop.example/mug", "Free shipping"} {
		if !strings.Contains(body, want) {
			t.Fatalf("ProductMessage body missing %q: %q", want, body)
		}
	}

	// 2. InteractiveMessage.Header.ProductMessage captures price, description, URL, and image with default MIME.
	interProd := &waE2E.Message{
		InteractiveMessage: &waE2E.InteractiveMessage{
			Header: &waE2E.InteractiveMessage_Header{
				Media: &waE2E.InteractiveMessage_Header_ProductMessage{
					ProductMessage: prodMsg.ProductMessage,
				},
			},
			Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Tap to buy")},
		},
	}
	mt, body, _, mimeType, _, _, mm, skip = extractContent(interProd)
	if skip || mt != "template" || mimeType != "image/jpeg" || mm.directPath != "/v/prod.jpg" ||
		!strings.Contains(body, "INR 1499.00") || !strings.Contains(body, "Double-walled anodized titanium") {
		t.Fatalf("unexpected InteractiveMessage.Header.ProductMessage parse: mt=%q mime=%q mm=%+v body=%q", mt, mimeType, mm, body)
	}

	// 3. Document caption + [document: filename] + default MIME across ButtonsMessage & FourRowTemplate.
	btnDoc := &waE2E.Message{
		ButtonsMessage: &waE2E.ButtonsMessage{
			Header: &waE2E.ButtonsMessage_DocumentMessage{
				DocumentMessage: &waE2E.DocumentMessage{
					FileName:   proto.String("invoice.pdf"),
					Caption:    proto.String("April invoice attached"),
					DirectPath: proto.String("/v/inv.pdf"),
				},
			},
			ContentText: proto.String("Please review"),
		},
	}
	mt, body, capTxt, mimeType, fn, _, _, skip := extractContent(btnDoc)
	if skip || mt != "template" || mimeType != "application/octet-stream" || fn != "invoice.pdf" ||
		capTxt != "April invoice attached" || !strings.Contains(body, "[document: invoice.pdf]") {
		t.Fatalf("unexpected ButtonsMessage doc parse: mt=%q mime=%q fn=%q cap=%q body=%q", mt, mimeType, fn, capTxt, body)
	}

	// 4. View-once preserved via event flags even when inner ImageMessage was unwrapped by whatsmeow.
	mgr := NewManager("", nil, nil)
	defer mgr.Close()
	voEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:   types.NewJID("919876543210", types.DefaultUserServer),
				Sender: types.NewJID("919876543210", types.DefaultUserServer),
			},
			ID: "vo_1", Timestamp: time.Now(), PushName: "Alice",
		},
		IsViewOnceV2: true,
		Message: &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{
				DirectPath: proto.String("/v/secret.jpg"),
				MediaKey:   []byte{9, 9},
			},
		},
	}
	parsedVO, _ := mgr.parseEventMsg(context.Background(), voEvt)
	if parsedVO == nil || parsedVO.Body != "[view-once image]" || parsedVO.MediaMime != "image/jpeg" {
		t.Fatalf("expected [view-once image] and default image/jpeg mime from IsViewOnceV2 event flag, got %+v", parsedVO)
	}

	// 5. AssociatedChildMessage inherits parent message ID from MessageContextInfo.MessageAssociation.
	childMsg := &waE2E.Message{
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageAssociation: &waE2E.MessageAssociation{
				ParentMessageKey: &waCommon.MessageKey{ID: proto.String("album_parent_42")},
			},
		},
		AssociatedChildMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ImageMessage: &waE2E.ImageMessage{
					DirectPath: proto.String("/v/album_photo_1.jpg"),
				},
			},
		},
	}
	mt, _, _, mimeType, _, replyTo, _, skip := extractContent(childMsg)
	if skip || mt != "image" || mimeType != "image/jpeg" || replyTo != "album_parent_42" {
		t.Fatalf("expected AssociatedChildMessage replyTo=album_parent_42, got mt=%q mime=%q replyTo=%q skip=%v", mt, mimeType, replyTo, skip)
	}

	// 6. ContactsArrayMessage includes vCard phone numbers.
	arrMsg := &waE2E.Message{
		ContactsArrayMessage: &waE2E.ContactsArrayMessage{
			Contacts: []*waE2E.ContactMessage{
				{DisplayName: proto.String("Alice"), Vcard: proto.String("BEGIN:VCARD\nTEL;waid=919876543210:+919876543210\nEND:VCARD")},
				{DisplayName: proto.String("Bob"), Vcard: proto.String("BEGIN:VCARD\nTEL:+14155551234\nEND:VCARD")},
			},
		},
	}
	mt, body, _, _, _, _, _, skip = extractContent(arrMsg)
	if skip || mt != "contact" || body != "[Contacts: Alice (+919876543210), Bob (+14155551234)]" {
		t.Fatalf("unexpected ContactsArrayMessage parse: mt=%q body=%q skip=%v", mt, body, skip)
	}
}

func TestHDPhotoInlineDownscalePreservesOriginal(t *testing.T) {
	// Generate a 1600x1200 noisy synthetic PNG well above 512 KiB.
	const w, h = 1600, 1200
	src := image.NewRGBA(image.Rect(0, 0, w, h))
	var seed uint32 = 0x12345678
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			seed = seed*1664525 + 1013904223
			src.SetRGBA(x, y, color.RGBA{
				R: uint8(seed >> 24),
				G: uint8(seed >> 16),
				B: uint8(seed >> 8),
				A: 255,
			})
		}
	}
	var pngBuf bytes.Buffer
	if err := png.Encode(&pngBuf, src); err != nil {
		t.Fatal(err)
	}
	if pngBuf.Len() <= maxInlineDownloadBytes {
		t.Fatalf("test fixture must exceed %d bytes, got %d", maxInlineDownloadBytes, pngBuf.Len())
	}

	destDir := t.TempDir()
	msg := db.Message{
		ChatJID:         "919876543210@s.whatsapp.net",
		ID:              "hd_img_1",
		MsgType:         "image",
		MediaMime:       "image/png",
		MediaFilename:   "big_photo.png",
		MediaFileLength: uint64(pngBuf.Len()),
	}
	outPath := mediaFilePath(destDir, msg.ChatJID, msg.ID, msg.MediaFilename, msg.MediaMime, msg.MsgType)
	if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outPath, pngBuf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager("", nil, nil)
	defer mgr.Close()
	gotPath, inlineBytes, err := mgr.DownloadMedia(context.Background(), msg, destDir)
	if err != nil {
		t.Fatalf("DownloadMedia cached HD image failed: %v", err)
	}
	if gotPath != outPath {
		t.Fatalf("expected path %q, got %q", outPath, gotPath)
	}
	if len(inlineBytes) == 0 || len(inlineBytes) > inlinePreviewDefaultBytes {
		t.Fatalf("expected downscaled inline JPEG <= %d bytes, got %d bytes", inlinePreviewDefaultBytes, len(inlineBytes))
	}
	if inlineBytes[0] != 0xff || inlineBytes[1] != 0xd8 {
		t.Fatalf("expected JPEG header on inline preview")
	}
	previewImg, _, err := image.Decode(bytes.NewReader(inlineBytes))
	if err != nil {
		t.Fatalf("decode inline preview: %v", err)
	}
	if previewImg.Bounds().Dx() > inlinePreviewMaxDim || previewImg.Bounds().Dy() > inlinePreviewMaxDim {
		t.Fatalf("expected preview longest edge <= %d, got %dx%d", inlinePreviewMaxDim, previewImg.Bounds().Dx(), previewImg.Bounds().Dy())
	}
	// Original file on disk must remain full-resolution untouched.
	fi, err := os.Stat(outPath)
	if err != nil || fi.Size() != int64(pngBuf.Len()) {
		t.Fatalf("expected original on-disk file intact (%d bytes), got size=%d err=%v", pngBuf.Len(), fi.Size(), err)
	}

	// Verify WACONNECT_MAX_INLINE_MEDIA_KB cap is honored.
	t.Setenv("WACONNECT_MAX_INLINE_MEDIA_KB", "80")
	_, smallInline, err := mgr.DownloadMedia(context.Background(), msg, destDir)
	if err != nil || len(smallInline) == 0 || len(smallInline) > 80*1024 {
		t.Fatalf("expected inline preview capped at 80 KiB, got %d bytes err=%v", len(smallInline), err)
	}
}

func TestFirewallSendAllowedExplicitlyBlockedAndCustomDownloadsDir(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	groupJID := "120363000000000088@g.us"
	aliceJID := "919876543210@s.whatsapp.net"
	blockedMemberJID := "919000000001@s.whatsapp.net"
	otherDM := "919000000002@s.whatsapp.net"

	// Configure allowlist mode: allow groupJID, explicitly block blockedMemberJID.
	if err := appDB.SetChatAllowed(ctx, groupJID, true); err != nil {
		t.Fatal(err)
	}
	if err := appDB.SetChatBlocked(ctx, blockedMemberJID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := appDB.SetFirewallMode(ctx, db.FirewallModeAllowlist); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(filepath.Join(dir, "whatsapp_session.db"), appDB, nil)
	defer mgr.Close()

	// 1. checkSendAllowed allows allowlisted group, blocks unallowlisted DM & status@broadcast.
	if err := mgr.checkSendAllowed(groupJID); err != nil {
		t.Fatalf("expected allowlisted group allowed, got %v", err)
	}
	if err := mgr.checkSendAllowed(otherDM); err == nil {
		t.Fatal("expected unallowlisted DM rejected by checkSendAllowed")
	}
	if err := mgr.checkSendAllowed("status@broadcast"); err == nil {
		t.Fatal("expected status@broadcast rejected by checkSendAllowed in allowlist mode")
	}
	if _, err := mgr.PostStatus(ctx, "hello", "", "", ""); err == nil {
		t.Fatal("expected PostStatus blocked in allowlist mode")
	}
	if _, err := mgr.DeleteStatus(ctx, "st_1"); err == nil {
		t.Fatal("expected DeleteStatus blocked in allowlist mode")
	}

	// 2. EmitEvent allows allowlisted group messages from unblocked members (even if member DM isn't allowlisted),
	//    while hiding messages from explicitly blocked group members!
	ch, unsub := mgr.SubscribeEvents()
	defer unsub()

	mgr.EmitEvent(LiveEvent{Type: "message", ChatJID: groupJID, SenderJID: aliceJID, Body: "visible in allowlisted group"})
	select {
	case ev := <-ch:
		if ev.Body != "visible in allowlisted group" {
			t.Fatalf("unexpected emitted event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("expected allowlisted group event from non-blocked member to be emitted")
	}

	mgr.EmitEvent(LiveEvent{Type: "message", ChatJID: groupJID, SenderJID: blockedMemberJID, Body: "secret from blocked member"})
	select {
	case ev := <-ch:
		t.Fatalf("expected explicitly blocked member hidden in group EmitEvent, got %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	// 3. send_allowlist mode permits reading otherDM (IsBlocked==false) while blocking checkSendAllowed!
	if _, err := appDB.SetFirewallMode(ctx, db.FirewallModeSendAllowlist); err != nil {
		t.Fatal(err)
	}
	if err := mgr.checkNotBlocked(otherDM); err != nil {
		t.Fatalf("expected read allowed in send_allowlist mode, got %v", err)
	}
	if err := mgr.checkSendAllowed(otherDM); err == nil {
		t.Fatal("expected send blocked in send_allowlist mode")
	}

	// 4. Custom downloadsDir strictly nested in dataDir allows media upload while blocking state DBs.
	customDL := filepath.Join(dir, "media_custom")
	if err := os.MkdirAll(customDL, 0o700); err != nil {
		t.Fatal(err)
	}
	pic := filepath.Join(customDL, "photo.jpg")
	_ = os.WriteFile(pic, []byte("jpg"), 0o600)
	sessFile := filepath.Join(dir, "whatsapp_session.db")
	_ = os.WriteFile(sessFile, []byte("db"), 0o600)

	// Without SetDownloadsDir, customDL inside dataDir is rejected.
	if _, _, err := mgr.safeReadUploadFile(pic, 1024); err == nil {
		t.Fatal("expected custom subdir inside dataDir blocked before SetDownloadsDir")
	}
	// With SetDownloadsDir(customDL), media inside customDL succeeds while session DB stays blocked.
	mgr.SetDownloadsDir(customDL)
	if data, _, err := mgr.safeReadUploadFile(pic, 1024); err != nil || string(data) != "jpg" {
		t.Fatalf("expected custom downloadsDir photo allowed, got err=%v", err)
	}
	if _, _, err := mgr.safeReadUploadFile(sessFile, 1024); err == nil {
		t.Fatal("expected whatsapp_session.db still blocked")
	}
	// Misconfigured SetDownloadsDir(dataDir root) MUST NOT allow reading state DBs!
	mgr.SetDownloadsDir(dir)
	if _, _, err := mgr.safeReadUploadFile(sessFile, 1024); err == nil {
		t.Fatal("expected root dataDir SetDownloadsDir to keep state DBs blocked")
	}
}

func TestPasskeyTimelockUndecryptableEphemeralAndMediaRetryError(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	mgr := NewManager("", appDB, nil)
	defer mgr.Close()

	// 1. Passkey request & confirmation populate StatusSnapshot cleanly.
	mgr.handleEvent(&events.PairPasskeyRequest{})
	snap := mgr.Status()
	if !snap.PasskeyRequired || snap.PasskeyMessage == "" {
		t.Fatalf("expected PasskeyRequired on PairPasskeyRequest, got %+v", snap)
	}
	mgr.handleEvent(&events.PairPasskeyConfirmation{Code: "1234-5678"})
	snap = mgr.Status()
	if !snap.PasskeyRequired || !strings.Contains(snap.PasskeyMessage, "1234-5678") {
		t.Fatalf("expected passkey confirmation code in status, got %+v", snap)
	}

	// 2. Reachout timelock updates StatusSnapshot and emits LiveEvent{Type:"timelock"}.
	ch, unsub := mgr.SubscribeEvents()
	defer unsub()
	untilTime := time.Now().Add(2 * time.Hour).Truncate(time.Second)
	mgr.handleEvent(&events.NotifyAccountReachoutTimelock{
		IsActive:            true,
		EnforcementType:     "reachout",
		TimeEnforcementEnds: jsontime.UnixString{Time: untilTime},
	})
	snap = mgr.Status()
	if !snap.TimelockActive || snap.TimelockUntil != untilTime.Unix() || snap.TimelockType != "reachout" {
		t.Fatalf("unexpected timelock snapshot: %+v", snap)
	}
	select {
	case ev := <-ch:
		if ev.Type != "timelock" {
			t.Fatalf("expected timelock live event, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("expected timelock LiveEvent emitted")
	}

	// 3. UndecryptableMessage stores visible placeholder & skips status@broadcast.
	peer := types.NewJID("919876543210", types.DefaultUserServer)
	mgr.handleEvent(&events.UndecryptableMessage{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: types.StatusBroadcastJID, Sender: peer},
			ID:            "st_undec_1", Timestamp: time.Now(),
		},
	})
	mgr.handleEvent(&events.UndecryptableMessage{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: peer, Sender: peer},
			ID:            "vo_undec_1", Timestamp: time.Now(), PushName: "Alice",
		},
		UnavailableType: events.UnavailableTypeViewOnce,
	})
	if m, _ := appDB.GetMessage(ctx, peer.String(), "vo_undec_1"); m == nil || m.Body != "[View-once media — open on your phone]" {
		t.Fatalf("expected view-once undecryptable placeholder, got %+v", m)
	}
	mgr.handleEvent(&events.UndecryptableMessage{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: peer, Sender: peer},
			ID:            "dec_fail_1", Timestamp: time.Now(), PushName: "Alice",
		},
	})
	if m, _ := appDB.GetMessage(ctx, peer.String(), "dec_fail_1"); m == nil || m.Body != "[Message could not be decrypted — check your phone]" {
		t.Fatalf("expected decrypt failure placeholder, got %+v", m)
	}

	// 4. Ephemeral timer persistence via ProtocolMessage_EPHEMERAL_SETTING & HistorySync & ContextInfo attachment.
	mgr.applyProtocolEvent(ctx, &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: peer}},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type:                waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum(),
				EphemeralExpiration: proto.Uint32(86400),
			},
		},
	}, nil)
	if exp := appDB.ChatEphemeralExpiration(peer.String()); exp != 86400 {
		t.Fatalf("expected persisted ephemeral expiration 86400, got %d", exp)
	}
	ci := mgr.attachChatEphemeral(peer.String(), nil)
	if ci == nil || ci.GetExpiration() != 86400 {
		t.Fatalf("expected attachChatEphemeral to set Expiration=86400, got %+v", ci)
	}

	// 5. HistorySync ON_DEMAND does not clobber archived/unread; regular HistorySync tracks progress.
	mgr.ingestHistorySync(ctx, &events.HistorySync{
		Data: &waHistorySync.HistorySync{
			SyncType: waHistorySync.HistorySync_RECENT.Enum(),
			Progress: proto.Uint32(60),
		},
	})
	if s := mgr.Status(); !s.SyncingHistory || s.HistoryProgress != 60 {
		t.Fatalf("expected SyncingHistory=true Progress=60, got %+v", s)
	}

	// 6. MediaRetry with Error wakes waiter immediately (instead of hanging 5s).
	key := mediaRetryKey(peer.String(), "m_err_1")
	w := &mediaRetryWaiter{mediaKey: []byte{1, 2, 3}, ch: make(chan mediaRetryResult, 1)}
	mgr.mu.Lock()
	mgr.mediaRetryWaiters = map[string]*mediaRetryWaiter{key: w}
	mgr.mu.Unlock()
	mgr.handleMediaRetry(ctx, &events.MediaRetry{
		ChatID:    peer,
		MessageID: "m_err_1",
		Error:     &events.MediaRetryError{Code: 2},
	})
	select {
	case res := <-w.ch:
		if res.err == nil {
			t.Fatal("expected immediate error from MediaRetry with evt.Error")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("media retry waiter did not wake immediately on error")
	}

	// 7. formatOrderDetails redacts OTPs.
	odStr := formatOrderDetails(&types.OrderDetails{
		ID: "ORD-1",
		Products: []types.OrderProduct{
			{Quantity: 1, Name: "Delivery OTP 482910", Currency: "INR", Price: 100000},
		},
	})
	if strings.Contains(odStr, "482910") {
		t.Fatalf("expected OTP redacted in formatOrderDetails, got %q", odStr)
	}
}

func TestReceiptAttributionEditedCaptionAltLIDsAndHistoryOnDemand(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = appDB.Close() }()

	ownPN := types.NewJID("919900000000", types.DefaultUserServer)
	ownLID := types.NewJID("999000111222333", types.HiddenUserServer)
	peer := types.NewJID("919876543210", types.DefaultUserServer)
	peerLID := types.NewJID("777666555444333", types.HiddenUserServer)

	mgr := NewManager("", appDB, nil)
	defer func() {
		mgr.mu.Lock()
		mgr.client = nil
		mgr.mu.Unlock()
		mgr.Close()
	}()
	mgr.mu.Lock()
	mgr.client = &whatsmeow.Client{Store: &store.Device{ID: &ownPN, LID: ownLID}}
	mgr.mu.Unlock()

	// 1. SenderAlt / RecipientAlt LID capture + Edited flag propagation.
	msgEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:         peerLID,
				Sender:       peerLID,
				SenderAlt:    peer,
				RecipientAlt: peer,
			},
			ID: "alt_1", Timestamp: time.Now(), PushName: "Alice",
		},
		IsEdit:  true,
		Message: &waE2E.Message{Conversation: proto.String("hello via lid")},
	}
	parsed, _ := mgr.parseEventMsg(ctx, msgEvt)
	if parsed == nil || parsed.ChatJID != peer.String() || parsed.SenderJID != peer.String() || !parsed.Edited {
		t.Fatalf("expected SenderAlt/RecipientAlt resolved to PN and Edited=true, got %+v", parsed)
	}
	if got := appDB.ResolveLID(peerLID.String()); got != peer.String() {
		t.Fatalf("expected LID persisted in db, got %q", got)
	}

	// 2. Edited media caption clear + live edit/revoke events.
	_ = appDB.UpsertMessage(ctx, db.Message{
		ChatJID: peer.String(), ID: "cap_1", SenderJID: peer.String(),
		Timestamp: time.Now().Unix(), MsgType: "image", MediaCaption: "Old caption",
	})
	ch, unsub := mgr.SubscribeEvents()
	defer unsub()
	editCapEvt := &events.Message{
		Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: peer, Sender: peer}, Timestamp: time.Now()},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("cap_1")},
				EditedMessage: &waE2E.Message{
					ImageMessage: &waE2E.ImageMessage{Caption: proto.String("")},
				},
			},
		},
	}
	if !mgr.applyProtocolEvent(ctx, editCapEvt, nil) {
		t.Fatal("expected image caption clear edit handled")
	}
	if m, _ := appDB.GetMessage(ctx, peer.String(), "cap_1"); m == nil || m.MediaCaption != "" || !m.Edited {
		t.Fatalf("expected cleared MediaCaption and Edited=true, got %+v", m)
	}
	select {
	case ev := <-ch:
		if ev.Type != "edit" || ev.MessageID != "cap_1" {
			t.Fatalf("expected edit LiveEvent, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("expected edit LiveEvent")
	}

	// 3. Receipt attribution skips ReceiptTypeSender and own JID.
	_ = appDB.UpsertMessage(ctx, db.Message{
		ChatJID: peer.String(), ID: "rcpt_1", SenderJID: ownPN.String(), FromMe: true,
		Timestamp: time.Now().Unix(), MsgType: "text", Body: "sent msg",
	})
	mgr.handleEvent(&events.Receipt{
		MessageSource: types.MessageSource{Chat: peer, Sender: ownPN},
		MessageIDs:    []types.MessageID{"rcpt_1"},
		Type:          types.ReceiptTypeSender,
		Timestamp:     time.Now(),
	})
	mgr.handleEvent(&events.Receipt{
		MessageSource: types.MessageSource{Chat: peer, Sender: ownLID},
		MessageIDs:    []types.MessageID{"rcpt_1"},
		Type:          types.ReceiptTypeRead,
		Timestamp:     time.Now(),
	})
	rcpts := appDB.ReceiptsForMessages(ctx, peer.String(), []string{"rcpt_1"})["rcpt_1"]
	if len(rcpts) != 0 {
		t.Fatalf("expected 0 receipt rows for ReceiptTypeSender/ownJID, got %+v", rcpts)
	}
	mgr.handleEvent(&events.Receipt{
		MessageSource: types.MessageSource{Chat: peer, Sender: peer},
		MessageIDs:    []types.MessageID{"rcpt_1"},
		Type:          types.ReceiptTypeRead,
		Timestamp:     time.Now(),
	})
	rcpts = appDB.ReceiptsForMessages(ctx, peer.String(), []string{"rcpt_1"})["rcpt_1"]
	if len(rcpts) != 1 || rcpts[0].ReaderJID != peer.String() {
		t.Fatalf("expected 1 receipt row from peer, got %+v", rcpts)
	}

	// 4. HistorySync ON_DEMAND must NOT clobber archived=true or unread=5, and uses max(LastMsgTS, ConvTS).
	histPeer := types.NewJID("919777777777", types.DefaultUserServer)
	_ = appDB.UpsertChats(ctx, []db.Chat{{
		JID: histPeer.String(), Name: "Bob", UnreadCount: 5, Archived: true, ArchivedSet: true, LastMessageAt: 1700000000,
	}})
	mgr.ingestHistorySync(ctx, &events.HistorySync{
		Data: &waHistorySync.HistorySync{
			SyncType: waHistorySync.HistorySync_ON_DEMAND.Enum(),
			Conversations: []*waHistorySync.Conversation{{
				ID:                    proto.String(histPeer.String()),
				Archived:              proto.Bool(false),
				UnreadCount:           proto.Uint32(0),
				LastMsgTimestamp:      proto.Uint64(1700000100),
				ConversationTimestamp: proto.Uint64(1700000500),
				EphemeralExpiration:   proto.Uint32(604800),
			}},
		},
	})
	chRow, err := appDB.GetChat(ctx, histPeer.String())
	if err != nil || chRow == nil {
		t.Fatalf("GetChat: %v", err)
	}
	if !chRow.Archived || chRow.UnreadCount != 5 || chRow.LastMessageAt != 1700000500 || chRow.EphemeralExpiration != 604800 {
		t.Fatalf("ON_DEMAND HistorySync violated metadata preservation: %+v", chRow)
	}

	// 5. Truncated cached file fails integrity check (does not return corrupted partial bytes).
	destDir := t.TempDir()
	truncMsg := db.Message{
		ChatJID: peer.String(), ID: "trunc_1", MsgType: "document",
		MediaMime: "application/pdf", MediaFilename: "report.pdf", MediaFileLength: 5000,
	}
	p := mediaFilePath(destDir, truncMsg.ChatJID, truncMsg.ID, truncMsg.MediaFilename, truncMsg.MediaMime, truncMsg.MsgType)
	_ = os.MkdirAll(filepath.Dir(p), 0o700)
	_ = os.WriteFile(p, []byte("partial"), 0o600)
	if _, _, err := mgr.DownloadMedia(ctx, truncMsg, destDir); err == nil {
		t.Fatal("expected truncated cached file to bypass cache hit and attempt re-download (failing when disconnected)")
	}

	// 6. SetWALogLevel handles all levels cleanly.
	for _, lvl := range []string{"OFF", "ERROR", "WARN", "INFO", "DEBUG", "invalid"} {
		mgr.SetWALogLevel(lvl)
	}
}
