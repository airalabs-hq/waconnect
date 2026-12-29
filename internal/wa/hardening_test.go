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
