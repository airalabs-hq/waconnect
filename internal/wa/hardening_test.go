package wa

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/airalabs-hq/waconnect/internal/db"
)

type fakeAppStateRunner struct {
	sendErrs  []error
	fetchErr  error
	sendCalls int
	fetchArgs []appstate.WAPatchName
}

func (f *fakeAppStateRunner) SendAppState(_ context.Context, _ appstate.PatchInfo) error {
	idx := f.sendCalls
	f.sendCalls++
	if idx < len(f.sendErrs) {
		return f.sendErrs[idx]
	}
	return nil
}

func (f *fakeAppStateRunner) FetchAppState(_ context.Context, name appstate.WAPatchName, fullSync, onlyIfNotSynced bool) error {
	if !fullSync || onlyIfNotSynced {
		return fmt.Errorf("expected fullSync=true, onlyIfNotSynced=false; got fullSync=%v onlyIfNotSynced=%v", fullSync, onlyIfNotSynced)
	}
	f.fetchArgs = append(f.fetchArgs, name)
	return f.fetchErr
}

func TestAppStateDivergenceRecovery(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager("", nil, nil)
	defer mgr.Close()

	patch := appstate.PatchInfo{Type: appstate.WAPatchRegularHigh}

	// 1. Healthy send does not trigger resync.
	okRunner := &fakeAppStateRunner{}
	if err := mgr.sendAppStateWithRecovery(ctx, okRunner, patch); err != nil {
		t.Fatalf("healthy send failed: %v", err)
	}
	if okRunner.sendCalls != 1 || len(okRunner.fetchArgs) != 0 {
		t.Fatalf("unexpected calls: send=%d fetch=%d", okRunner.sendCalls, len(okRunner.fetchArgs))
	}

	// 2. Non-divergence error passes through without resync.
	netErr := errors.New("temporary network timeout")
	netRunner := &fakeAppStateRunner{sendErrs: []error{netErr}}
	if err := mgr.sendAppStateWithRecovery(ctx, netRunner, patch); !errors.Is(err, netErr) {
		t.Fatalf("expected %v, got %v", netErr, err)
	}
	if len(netRunner.fetchArgs) != 0 {
		t.Fatalf("non-divergence error should not trigger FetchAppState")
	}

	// 3. Diverged LTHash triggers serialized retry -> FetchAppState(fullSync=true) -> retry succeeds.
	divErr := fmt.Errorf("%w: %w", whatsmeow.ErrAppStateUpdate, appstate.ErrMismatchingLTHash)
	divRunner := &fakeAppStateRunner{sendErrs: []error{divErr, divErr, nil}}
	if err := mgr.sendAppStateWithRecovery(ctx, divRunner, patch); err != nil {
		t.Fatalf("expected recovery to succeed, got %v", err)
	}
	if divRunner.sendCalls != 3 || len(divRunner.fetchArgs) != 1 || divRunner.fetchArgs[0] != appstate.WAPatchRegularHigh {
		t.Fatalf("unexpected recovery sequence: sends=%d fetches=%v", divRunner.sendCalls, divRunner.fetchArgs)
	}

	// 4. Failed full resync surfaces wrapped error.
	resyncFail := errors.New("server 503")
	failRunner := &fakeAppStateRunner{sendErrs: []error{divErr, divErr}, fetchErr: resyncFail}
	err := mgr.sendAppStateWithRecovery(ctx, failRunner, patch)
	if !errors.Is(err, appstate.ErrMismatchingLTHash) || !errors.Is(err, resyncFail) {
		t.Fatalf("expected wrapped divergence+resync error, got %v", err)
	}
}

func TestResolveMentionJIDsLIDAndPN(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	if err := appDB.UpsertLID(ctx, "123456789012345@lid", "919876543210@s.whatsapp.net"); err != nil {
		t.Fatalf("upsert lid: %v", err)
	}
	if err := appDB.UpsertLID(ctx, "999888777666555@lid", "911112223334@s.whatsapp.net"); err != nil {
		t.Fatalf("upsert lid 2: %v", err)
	}
	if err := appDB.SetChatBlocked(ctx, "911112223334@s.whatsapp.net", true); err != nil {
		t.Fatalf("block chat: %v", err)
	}

	mgr := NewManager("", appDB, nil)
	defer mgr.Close()

	lidGroup := types.NewJID("120363000000000001", types.GroupServer)
	pnGroup := types.NewJID("120363000000000002", types.GroupServer)
	mgr.setGroupAddressingMode(lidGroup.String(), types.AddressingModeLID)
	mgr.setGroupAddressingMode(pnGroup.String(), types.AddressingModePN)

	// LID-addressed group: phone mention converts to @lid, explicit @lid stays @lid, deduplicated.
	gotLID, err := mgr.resolveMentionJIDs(ctx, nil, lidGroup, []string{
		"919876543210@s.whatsapp.net",
		"123456789012345@lid",
		"555444333222111@lid",
	})
	if err != nil {
		t.Fatalf("resolve LID mentions: %v", err)
	}
	if len(gotLID) != 2 || gotLID[0] != "123456789012345@lid" || gotLID[1] != "555444333222111@lid" {
		t.Fatalf("expected [@lid, unmapped @lid], got %v", gotLID)
	}

	// PN-addressed group: @lid resolves to canonical @s.whatsapp.net.
	gotPN, err := mgr.resolveMentionJIDs(ctx, nil, pnGroup, []string{"123456789012345@lid"})
	if err != nil {
		t.Fatalf("resolve PN mentions: %v", err)
	}
	if len(gotPN) != 1 || gotPN[0] != "919876543210@s.whatsapp.net" {
		t.Fatalf("expected phone JID in PN group, got %v", gotPN)
	}

	// Privacy firewall blocks mention even when referenced via @lid alias.
	if _, err := mgr.resolveMentionJIDs(ctx, nil, lidGroup, []string{"999888777666555@lid"}); err == nil {
		t.Fatal("expected blocked contact @lid mention to be rejected by privacy firewall")
	}
}

func TestHistorySyncEmbeddedReactions(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	mgr := NewManager("", appDB, nil)
	defer mgr.Close()

	localLIDs := map[string]string{
		"111222333444@lid": "919876543210@s.whatsapp.net",
	}
	chatJID := "120363000000000099@g.us"
	raw := []*waWeb.Reaction{
		{
			Key: &waCommon.MessageKey{
				RemoteJID:   proto.String(chatJID),
				Participant: proto.String("111222333444@lid"),
				FromMe:      proto.Bool(false),
				ID:          proto.String("msg-1"),
			},
			Text:              proto.String("🔥"),
			SenderTimestampMS: proto.Int64(1700000500000),
		},
		{
			Key: &waCommon.MessageKey{
				RemoteJID:   proto.String(chatJID),
				Participant: proto.String("919999999999@s.whatsapp.net"),
				FromMe:      proto.Bool(false),
				ID:          proto.String("msg-1"),
			},
			Text:              proto.String("👍"),
			SenderTimestampMS: proto.Int64(1700000600000),
		},
	}

	recs := mgr.extractHistoryEmbeddedReactions(ctx, chatJID, "msg-1", 1700000100, raw, localLIDs)
	if len(recs) != 2 {
		t.Fatalf("expected 2 embedded reactions, got %d", len(recs))
	}
	if recs[0].SenderJID != "919876543210@s.whatsapp.net" || recs[0].Emoji != "🔥" || recs[0].Timestamp != 1700000500 {
		t.Fatalf("unexpected first reaction: %+v", recs[0])
	}
	if recs[1].SenderJID != "919999999999@s.whatsapp.net" || recs[1].Emoji != "👍" {
		t.Fatalf("unexpected second reaction: %+v", recs[1])
	}

	// Verify round-trip persistence into SQLite and visibility in ReadThread.
	if err := appDB.UpsertBatch(ctx, db.Batch{
		Chats: []db.Chat{{JID: chatJID, Name: "Team", IsGroup: true}},
		Messages: []db.Message{{
			ChatJID: chatJID, ID: "msg-1", SenderJID: "919999999999@s.whatsapp.net",
			Timestamp: 1700000100, MsgType: "text", Body: "shipped!",
		}},
		Reactions: recs,
	}); err != nil {
		t.Fatalf("upsert batch: %v", err)
	}
	tallies := appDB.ReactionsForMessages(ctx, chatJID, []string{"msg-1"})
	if len(tallies["msg-1"]) != 2 {
		t.Fatalf("expected 2 persisted reaction tallies on msg-1, got %+v", tallies["msg-1"])
	}
}

func TestPhoneOfOfficialWhatsAppAccount(t *testing.T) {
	if got := phoneOf("0@s.whatsapp.net"); got != "" {
		t.Fatalf("expected empty phone for official WhatsApp system JID, got %q", got)
	}
	if got := phoneOf("919876543210@s.whatsapp.net"); got != "919876543210" {
		t.Fatalf("expected 919876543210, got %q", got)
	}
	if got := phoneOf("120363000000@g.us"); got != "" {
		t.Fatalf("expected empty phone for group JID, got %q", got)
	}
}

func TestSessionDBPermissionsHardened(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file mode check skipped on Windows")
	}
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatalf("open app db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	sessPath := filepath.Join(dir, "whatsmeow.db")
	mgr := NewManager(sessPath, appDB, nil)
	defer mgr.Close()

	mgr.mu.Lock()
	err = mgr.openClientLocked(context.Background())
	mgr.mu.Unlock()
	if err != nil {
		t.Fatalf("openClientLocked: %v", err)
	}
	fi, err := os.Stat(sessPath)
	if err != nil {
		t.Fatalf("stat session db: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on whatsmeow.db, got %04o", fi.Mode().Perm())
	}
}

func TestNonLogoutEventsPreserveSession(t *testing.T) {
	dir := t.TempDir()
	appDB, err := db.Open(filepath.Join(dir, "waconnect.db"))
	if err != nil {
		t.Fatalf("open app db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	sessPath := filepath.Join(dir, "whatsapp_session.db")
	mgr := NewManager(sessPath, appDB, nil)
	defer mgr.Close()

	mgr.mu.Lock()
	err = mgr.openClientLocked(context.Background())
	mgr.mu.Unlock()
	if err != nil {
		t.Fatalf("openClientLocked: %v", err)
	}

	cases := []struct {
		name      string
		evt       any
		wantState string
	}{
		{"ClientOutdated", &events.ClientOutdated{}, "client_outdated"},
		{"StreamReplaced", &events.StreamReplaced{}, "stream_replaced"},
		{"TemporaryBan", &events.TemporaryBan{Code: events.TempBanSentToTooManyPeople, Expire: 5 * time.Minute}, "temp_banned"},
		{"ConnectFailure", &events.ConnectFailure{Reason: events.ConnectFailureServiceUnavailable}, "connect_failed"},
	}

	for _, tc := range cases {
		mgr.handleEvent(tc.evt)
		snap := mgr.Status()
		if snap.State != tc.wantState {
			t.Fatalf("%s: expected state %q, got %q", tc.name, tc.wantState, snap.State)
		}
		if snap.LastError == "" {
			t.Fatalf("%s: expected actionable LastError", tc.name)
		}
		if _, err := os.Stat(sessPath); err != nil {
			t.Fatalf("%s: expected session DB preserved, stat err=%v", tc.name, err)
		}
		mgr.mu.RLock()
		cliStillAlive := mgr.client != nil && mgr.sessionDB != nil
		mgr.mu.RUnlock()
		if !cliStillAlive {
			t.Fatalf("%s: must not wipe client or sessionDB on non-logout event", tc.name)
		}
	}
}

type fakeReconnectClient struct {
	connected    bool
	presenceErr  error
	connectErr   error
	connectCalls int
	resetCalls   int
	probeCalls   int
}

func (f *fakeReconnectClient) IsConnected() bool { return f.connected }
func (f *fakeReconnectClient) Connect() error {
	f.connectCalls++
	if f.connectErr == nil {
		f.connected = true
	}
	return f.connectErr
}
func (f *fakeReconnectClient) ResetConnection() { f.resetCalls++ }
func (f *fakeReconnectClient) SendPresence(_ context.Context, _ types.Presence) error {
	f.probeCalls++
	return f.presenceErr
}

func TestReconnectWatchdogAndBackoffCap(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager("", nil, nil)
	defer mgr.Close()

	// 1. Terminal state classification.
	for _, st := range []string{"client_outdated", "stream_replaced", "temp_banned", "logged_out", "pairing"} {
		if !isTerminalWAState(st, 0) {
			t.Fatalf("expected %q to be terminal", st)
		}
	}
	if !isTerminalWAState("connect_failed", events.ConnectFailureClientOutdated) {
		t.Fatal("expected connect_failed(405) to be terminal")
	}
	if !isTerminalWAState("connect_failed", events.ConnectFailureLoggedOut) {
		t.Fatal("expected connect_failed(401) to be terminal")
	}
	if isTerminalWAState("connect_failed", events.ConnectFailureServiceUnavailable) {
		t.Fatal("expected connect_failed(503) to be retryable")
	}
	if isTerminalWAState("disconnected", 0) || isTerminalWAState("error", 0) {
		t.Fatal("expected disconnected/error to be retryable")
	}

	now := time.Now()
	staleSince := now.Add(-2 * time.Minute)
	recentSince := now.Add(-10 * time.Second)

	// 2. Sleep/wake wall-clock jump on healthy connected socket probes without resetting.
	healthy := &fakeReconnectClient{connected: true}
	if got := mgr.evaluateReconnectTick(ctx, healthy, true, "connected", 0, time.Time{}, now, true); got != reconnectActionProbeOK {
		t.Fatalf("expected probe OK on healthy wake socket, got %v", got)
	}
	if healthy.probeCalls != 1 || healthy.resetCalls != 0 {
		t.Fatalf("expected 1 probe and 0 resets, got probe=%d reset=%d", healthy.probeCalls, healthy.resetCalls)
	}

	// 3. Sleep/wake jump on half-open dead socket resets connection immediately.
	halfOpen := &fakeReconnectClient{connected: true, presenceErr: errors.New("i/o timeout")}
	if got := mgr.evaluateReconnectTick(ctx, halfOpen, true, "connected", 0, time.Time{}, now, true); got != reconnectActionReset {
		t.Fatalf("expected reset on dead wake socket, got %v", got)
	}
	if halfOpen.probeCalls != 1 || halfOpen.resetCalls != 1 {
		t.Fatalf("expected 1 probe and 1 reset, got probe=%d reset=%d", halfOpen.probeCalls, halfOpen.resetCalls)
	}

	// 4. Recent disconnect respects grace period so whatsmeow native loop runs first.
	recent := &fakeReconnectClient{connected: false}
	if got := mgr.evaluateReconnectTick(ctx, recent, true, "disconnected", 0, recentSince, now, false); got != reconnectActionNone {
		t.Fatalf("expected grace-period noop, got %v", got)
	}

	// 5. Prolonged disconnect or boot-while-offline error triggers reconnect.
	stuck := &fakeReconnectClient{connected: false}
	if got := mgr.evaluateReconnectTick(ctx, stuck, true, "error", 0, staleSince, now, false); got != reconnectActionConnect {
		t.Fatalf("expected reconnect on stuck error state, got %v", got)
	}
	if stuck.connectCalls != 1 {
		t.Fatalf("expected 1 Connect call, got %d", stuck.connectCalls)
	}

	// 6. Terminal states NEVER get reconnected by watchdog.
	blocked := &fakeReconnectClient{connected: false}
	if got := mgr.evaluateReconnectTick(ctx, blocked, true, "client_outdated", 0, staleSince, now, false); got != reconnectActionNone {
		t.Fatalf("expected noop for client_outdated, got %v", got)
	}
	if blocked.connectCalls != 0 {
		t.Fatalf("must not reconnect client_outdated")
	}

	// 7. AutoReconnectHook caps AutoReconnectErrors at maxAutoReconnectErrors and halts on terminal state.
	cli := &whatsmeow.Client{AutoReconnectErrors: 99}
	mgr.mu.Lock()
	mgr.client = cli
	mgr.state = "disconnected"
	mgr.mu.Unlock()
	hook := mgr.makeAutoReconnectHook(cli)
	if !hook(errors.New("dial tcp: no route to host")) {
		t.Fatal("expected AutoReconnectHook to continue on transient error")
	}
	if cli.AutoReconnectErrors != maxAutoReconnectErrors {
		t.Fatalf("expected AutoReconnectErrors capped at %d, got %d", maxAutoReconnectErrors, cli.AutoReconnectErrors)
	}
	mgr.mu.Lock()
	mgr.state = "stream_replaced"
	mgr.mu.Unlock()
	if hook(errors.New("replaced")) {
		t.Fatal("expected AutoReconnectHook to halt on stream_replaced")
	}
	mgr.mu.Lock()
	mgr.client = nil
	mgr.mu.Unlock()
}

func TestPtvVideoNoteRichFallbacksAndUnknownPlaceholder(t *testing.T) {
	// 1. Circular video note (PtvMessage) preserves video type, duration, caption, and media pointer.
	ptv := &waE2E.Message{
		PtvMessage: &waE2E.VideoMessage{
			Seconds:    proto.Uint32(14),
			Caption:    proto.String("quick update"),
			Mimetype:   proto.String("video/mp4"),
			DirectPath: proto.String("/v/ptv123"),
			FileLength: proto.Uint64(42000),
		},
	}
	mt, body, capTxt, mime, _, _, mm, skip := extractContent(ptv)
	if skip || mt != "video" || body != "[video note, 14s]" || capTxt != "quick update" || mime != "video/mp4" || mm.directPath != "/v/ptv123" {
		t.Fatalf("unexpected PtvMessage parse: mt=%q body=%q cap=%q mime=%q mm=%+v skip=%v", mt, body, capTxt, mime, mm, skip)
	}

	// 2. Newer FutureProofMessage wrappers (SpoilerMessage / BotForwardedMessage) unwrap cleanly.
	spoiler := &waE2E.Message{
		SpoilerMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{Conversation: proto.String("hidden surprise")},
		},
	}
	mt, body, _, _, _, _, _, skip = extractContent(spoiler)
	if skip || mt != "text" || body != "hidden surprise" {
		t.Fatalf("unexpected SpoilerMessage unwrap: mt=%q body=%q skip=%v", mt, body, skip)
	}

	// 3. Payment request & sticker pack produce clean readable bodies.
	pay := &waE2E.Message{
		RequestPaymentMessage: &waE2E.RequestPaymentMessage{
			CurrencyCodeIso4217: proto.String("INR"),
			Amount1000:          proto.Uint64(250000),
			NoteMessage:         &waE2E.Message{Conversation: proto.String("Dinner split")},
		},
	}
	mt, body, _, _, _, _, _, skip = extractContent(pay)
	if skip || mt != "template" || body != "[Payment request: INR 250.00 | Dinner split]" {
		t.Fatalf("unexpected RequestPaymentMessage parse: mt=%q body=%q skip=%v", mt, body, skip)
	}

	// 4. Unrecognized user-visible message type becomes a placeholder instead of silently vanishing.
	unknown := &waE2E.Message{
		MusicMessage: &waE2E.MusicMessage{},
	}
	mt, body, _, _, _, _, _, skip = extractContent(unknown)
	if skip || mt != "unsupported" || body != "[Unsupported message: music]" {
		t.Fatalf("expected unsupported placeholder for MusicMessage, got mt=%q body=%q skip=%v", mt, body, skip)
	}

	// 5. Pure protocol/crypto noise stays skipped.
	for _, noise := range []*waE2E.Message{
		{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("123@g.us")}},
		{MessageContextInfo: &waE2E.MessageContextInfo{}},
		{ProtocolMessage: &waE2E.ProtocolMessage{}},
	} {
		if _, _, _, _, _, _, _, s := extractContent(noise); !s {
			t.Fatalf("expected non-content message %v to remain skipped", noise)
		}
	}

	// 6. AlbumMessage is parsed as a visible album placeholder preserving counts & reply context.
	album := &waE2E.Message{
		AlbumMessage: &waE2E.AlbumMessage{
			ExpectedImageCount: proto.Uint32(3),
			ExpectedVideoCount: proto.Uint32(1),
			ContextInfo:        &waE2E.ContextInfo{StanzaID: proto.String("orig_album_reply")},
		},
	}
	var r2 string
	mt, body, _, _, _, r2, _, skip = extractContent(album)
	if skip || mt != "album" || body != "[Album: 3 photo(s), 1 video(s)]" || r2 != "orig_album_reply" {
		t.Fatalf("unexpected AlbumMessage parse: mt=%q body=%q r2=%q skip=%v", mt, body, r2, skip)
	}
}

func TestExtractQuotedFallbackAttributionAndPreview(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	if err := appDB.UpsertContact(ctx, db.Contact{
		JID:      "919876543210@s.whatsapp.net",
		FullName: "Priya",
	}); err != nil {
		t.Fatalf("upsert contact: %v", err)
	}
	mgr := NewManager("", appDB, nil)
	defer mgr.Close()

	replyMsg := &waE2E.Message{
		ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text: proto.String("Sounds great!"),
			ContextInfo: &waE2E.ContextInfo{
				StanzaID:    proto.String("old-msg-42"),
				Participant: proto.String("919876543210@s.whatsapp.net"),
				QuotedMessage: &waE2E.Message{
					DocumentMessage: &waE2E.DocumentMessage{
						FileName: proto.String("budget_2027.pdf"),
						Caption:  proto.String("Updated numbers"),
					},
				},
			},
		},
	}

	part, prev := extractQuotedFallback(replyMsg)
	if part != "919876543210@s.whatsapp.net" || prev != "[document: budget_2027.pdf] Updated numbers" {
		t.Fatalf("unexpected quoted fallback: part=%q prev=%q", part, prev)
	}

	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:   types.NewJID("120363000000000011", types.GroupServer),
				Sender: types.NewJID("919111222333", types.DefaultUserServer),
			},
			ID:        "reply-99",
			Timestamp: time.Now(),
			PushName:  "Arjun",
		},
		Message: replyMsg,
	}
	parsed, _ := mgr.parseEventMsg(ctx, evt)
	if parsed == nil {
		t.Fatal("expected parsed reply message")
	}
	if parsed.ReplyToID != "old-msg-42" || parsed.ReplySender != "Priya" || parsed.ReplyPreview != "[document: budget_2027.pdf] Updated numbers" {
		t.Fatalf("unexpected parsed reply metadata: id=%q sender=%q preview=%q", parsed.ReplyToID, parsed.ReplySender, parsed.ReplyPreview)
	}
}

func TestRound2LIDRepliesForwardedTagsInlineMentionsAndCaptionEdits(t *testing.T) {
	ctx := context.Background()
	appDB, err := db.Open(":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = appDB.Close() }()

	if err := appDB.UpsertLID(ctx, "123456789012345@lid", "919876543210@s.whatsapp.net"); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager("", appDB, nil)
	defer mgr.Close()

	lidGroup := types.NewJID("120363000000000077", types.GroupServer)
	mgr.setGroupAddressingMode(lidGroup.String(), types.AddressingModeLID)

	// 1. LID-addressed group quote-reply converts participant PN -> @lid AND falls back to [image] for captionless media.
	captionlessImg := &db.Message{
		ChatJID: lidGroup.String(), ID: "img_1", SenderJID: "919876543210@s.whatsapp.net",
		SenderName: "Rahul", MsgType: "image",
	}
	ci := mgr.buildReplyContextInfoForTarget(ctx, nil, lidGroup, "img_1", captionlessImg)
	if ci.GetParticipant() != "123456789012345@lid" {
		t.Fatalf("expected LID participant in LID group reply, got %q", ci.GetParticipant())
	}
	if ci.GetQuotedMessage().GetConversation() != "[image]" {
		t.Fatalf("expected [image] quote fallback for captionless photo, got %q", ci.GetQuotedMessage().GetConversation())
	}

	// 2. resolveGroupParticipantForTarget maps PN -> @lid for reactions & admin deletes in LID groups.
	gotP := mgr.resolveGroupParticipantForTarget(ctx, nil, lidGroup, types.NewJID("919876543210", types.DefaultUserServer))
	if gotP.String() != "123456789012345@lid" {
		t.Fatalf("expected @lid participant, got %q", gotP.String())
	}

	// 3. Incoming forwarded & viral-forwarded messages get explicit tags.
	fwdEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: types.NewJID("919876543210", types.DefaultUserServer), Sender: types.NewJID("919876543210", types.DefaultUserServer)},
			ID:            "fwd_1", Timestamp: time.Now(), PushName: "Rahul",
		},
		Message: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text:        proto.String("Free iPhone click here"),
			ContextInfo: &waE2E.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(7)},
		}},
	}
	parsedFwd, _ := mgr.parseEventMsg(ctx, fwdEvt)
	if parsedFwd == nil || parsedFwd.Body != "[Forwarded many times] Free iPhone click here" {
		t.Fatalf("expected [Forwarded many times] prefix, got %+v", parsedFwd)
	}

	fwdImgEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: types.NewJID("919876543210", types.DefaultUserServer), Sender: types.NewJID("919876543210", types.DefaultUserServer)},
			ID:            "fwd_2", Timestamp: time.Now(), PushName: "Rahul",
		},
		Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
			Caption:     proto.String("Meme"),
			ContextInfo: &waE2E.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(1)},
		}},
	}
	parsedFwdImg, _ := mgr.parseEventMsg(ctx, fwdImgEvt)
	if parsedFwdImg == nil || parsedFwdImg.Body != "[Forwarded] [image]" || parsedFwdImg.MediaCaption != "Meme" {
		t.Fatalf("expected [Forwarded] [image] with caption, got %+v", parsedFwdImg)
	}

	// 4. Auto-detect inline @<digits> mentions while ignoring emails.
	gotMentions := extractInlineMentions("Hey @919876543210 and @123456789012345 check mail@12345678.com!")
	if len(gotMentions) != 2 || gotMentions[0] != "919876543210@s.whatsapp.net" || gotMentions[1] != "123456789012345@lid" {
		t.Fatalf("unexpected inline mentions: %v", gotMentions)
	}

	// 5. buildEditPayload builds ImageMessage/DocumentMessage caption edits when media pointers exist.
	imgOrig := &db.Message{
		MsgType: "image", MediaMime: "image/jpeg", MediaDirectPath: "/v/img1",
		MediaKey: []byte("k"), MediaFileLength: 1024,
	}
	edImg := buildEditPayload(imgOrig, "Fixed caption @919876543210", []string{"123456789012345@lid"})
	if edImg.GetImageMessage() == nil || edImg.GetImageMessage().GetCaption() != "Fixed caption @919876543210" ||
		len(edImg.GetImageMessage().GetContextInfo().GetMentionedJID()) != 1 {
		t.Fatalf("expected ImageMessage caption edit payload with mention, got %+v", edImg)
	}
	txtEd := buildEditPayload(&db.Message{MsgType: "text"}, "Fixed text", nil)
	if txtEd.GetConversation() != "Fixed text" {
		t.Fatalf("expected Conversation edit for plain text, got %+v", txtEd)
	}
}
