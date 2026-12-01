package wa

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/airalabs-hq/waconnect/internal/db"
)

type StatusSnapshot struct {
	State       string `json:"state"`
	Paired      bool   `json:"paired"`
	Connected   bool   `json:"connected"`
	JID         string `json:"jid,omitempty"`
	Phone       string `json:"phone,omitempty"`
	PushName    string `json:"push_name,omitempty"`
	QRCode      string `json:"qr_code,omitempty"`
	QRPNG       []byte `json:"-"`
	QRASCII     string `json:"qr_ascii,omitempty"`
	PairingCode string `json:"pairing_code,omitempty"`
	LastError   string `json:"last_error,omitempty"`
	UpdatedAt   int64  `json:"updated_at"`
}

type DownloadResult struct {
	FilePath string `json:"file_path"`
	MimeType string `json:"mime_type,omitempty"`
	Filename string `json:"filename,omitempty"`
	MsgType  string `json:"msg_type"`
	Caption  string `json:"caption,omitempty"`
	Bytes    int    `json:"bytes"`
	Cached   bool   `json:"cached"`
}

// Controller abstracts WhatsApp operations for the MCP server and tests.
type Controller interface {
	SendText(ctx context.Context, chatJID, text, replyToID string) (string, error)
	SendReaction(ctx context.Context, chatJID, targetMsgID, emoji string) (string, error)
	DownloadMedia(ctx context.Context, chatJID, msgID string) (DownloadResult, error)
	Status() StatusSnapshot
	RestartPairing(ctx context.Context) error
	PairWithPhone(ctx context.Context, phone string) (string, error)
	ResetSession(ctx context.Context, restartQR bool) error
	WaitForQR(ctx context.Context, timeout time.Duration) StatusSnapshot
}

// Manager owns the single whatsmeow Linked Device lifecycle and batched SQLite sync.
type Manager struct {
	sessionDBPath string
	mediaDir      string
	db            *db.DB
	logger        *log.Logger

	mu          sync.RWMutex
	sessionDB   *sql.DB
	client      *whatsmeow.Client
	state       string
	qrCode      string
	qrPNG       []byte
	qrASCII     string
	pairingCode string
	lastError   string
	updatedAt   int64
	pairCancel  context.CancelFunc
}

func NewManager(sessionDBPath string, database *db.DB, logger *log.Logger) *Manager {
	if logger == nil {
		logger = log.Default()
	}
	return &Manager{
		sessionDBPath: sessionDBPath,
		mediaDir:      filepath.Join(filepath.Dir(sessionDBPath), "media"),
		db:            database,
		logger:        logger,
		state:         "disconnected",
		updatedAt:     time.Now().Unix(),
	}
}

func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.initLocked(ctx, true)
}

func (m *Manager) initLocked(ctx context.Context, startQR bool) error {
	if err := m.openClientLocked(ctx); err != nil {
		m.state, m.lastError, m.updatedAt = "error", err.Error(), time.Now().Unix()
		return err
	}
	if m.client.Store.ID == nil {
		m.state, m.lastError, m.updatedAt = "pairing", "", time.Now().Unix()
		if startQR {
			return m.startQRLocked()
		}
		return nil
	}
	m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "", nil, "", "", ""
	if err := m.client.Connect(); err != nil {
		m.state, m.lastError, m.updatedAt = "error", err.Error(), time.Now().Unix()
		return fmt.Errorf("connect whatsapp: %w", err)
	}
	return nil
}

func (m *Manager) openClientLocked(ctx context.Context) error {
	if m.client != nil {
		m.client.Disconnect()
		m.client = nil
	}
	if m.sessionDB != nil {
		_ = m.sessionDB.Close()
		m.sessionDB = nil
	}
	sDB, err := sql.Open("sqlite", db.DSN(m.sessionDBPath, false))
	if err != nil {
		return fmt.Errorf("open session sqlite: %w", err)
	}
	sDB.SetMaxOpenConns(1)
	sDB.SetMaxIdleConns(1)

	container := sqlstore.NewWithDB(sDB, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		_ = sDB.Close()
		return fmt.Errorf("upgrade whatsmeow store: %w", err)
	}
	dev, err := container.GetFirstDevice(ctx)
	if err != nil {
		_ = sDB.Close()
		return fmt.Errorf("get device: %w", err)
	}
	cli := whatsmeow.NewClient(dev, waLog.Noop)
	cli.AddEventHandler(m.handleEvent)
	m.sessionDB, m.client = sDB, cli
	return nil
}

func (m *Manager) startQRLocked() error {
	if m.pairCancel != nil {
		m.pairCancel()
		m.pairCancel = nil
	}
	if m.client == nil {
		return fmt.Errorf("whatsapp client not initialized")
	}
	if m.client.IsConnected() {
		m.client.Disconnect()
	}
	pCtx, cancel := context.WithCancel(context.Background())
	m.pairCancel = cancel
	qrChan, err := m.client.GetQRChannel(pCtx)
	if err != nil {
		cancel()
		return fmt.Errorf("get QR channel: %w", err)
	}
	if err := m.client.Connect(); err != nil {
		cancel()
		return fmt.Errorf("connect for pairing: %w", err)
	}
	go func() {
		for item := range qrChan {
			m.mu.Lock()
			switch item.Event {
			case "code":
				m.state, m.qrCode, m.lastError = "pairing", item.Code, ""
				if qr, err := qrcode.New(item.Code, qrcode.Medium); err == nil {
					if png, err := qr.PNG(280); err == nil {
						m.qrPNG = png
					}
					m.qrASCII = qr.ToSmallString(false)
				}
			case "success":
				m.state, m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "connected", "", nil, "", "", ""
			case "timeout":
				m.state, m.qrCode, m.qrPNG, m.qrASCII = "disconnected", "", nil, ""
				m.lastError = "QR code expired — call wa_pair again for a fresh QR"
			default:
				m.lastError = "pairing event: " + item.Event
			}
			m.updatedAt = time.Now().Unix()
			m.mu.Unlock()
		}
	}()
	return nil
}

func (m *Manager) RestartPairing(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.client != nil && m.client.Store.ID != nil {
		return fmt.Errorf("already paired as %s", m.client.Store.ID.User)
	}
	if m.client == nil {
		if err := m.openClientLocked(ctx); err != nil {
			return err
		}
	}
	m.pairingCode, m.lastError = "", ""
	return m.startQRLocked()
}

func (m *Manager) PairWithPhone(ctx context.Context, phone string) (string, error) {
	digits := cleanDigits(phone)
	if len(digits) < 7 {
		return "", fmt.Errorf("enter full international phone number with country code (digits only, e.g. 919876543210)")
	}
	m.mu.Lock()
	if m.client == nil {
		if err := m.openClientLocked(ctx); err != nil {
			m.mu.Unlock()
			return "", err
		}
	}
	if m.client.Store.ID != nil {
		jid := m.client.Store.ID.User
		m.mu.Unlock()
		return "", fmt.Errorf("already paired as %s", jid)
	}
	if !m.client.IsConnected() {
		if err := m.startQRLocked(); err != nil {
			m.mu.Unlock()
			return "", err
		}
	}
	cli := m.client
	m.mu.Unlock()

	time.Sleep(1500 * time.Millisecond)
	code, err := cli.PairPhone(ctx, digits, true, whatsmeow.PairClientChrome, "Chrome (macOS)")
	if err != nil {
		m.mu.Lock()
		m.lastError, m.updatedAt = err.Error(), time.Now().Unix()
		m.mu.Unlock()
		return "", fmt.Errorf("request pairing code: %w", err)
	}
	m.mu.Lock()
	m.state, m.pairingCode, m.lastError, m.updatedAt = "pairing", code, "", time.Now().Unix()
	m.mu.Unlock()
	return code, nil
}

func (m *Manager) ResetSession(ctx context.Context, restartQR bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pairCancel != nil {
		m.pairCancel()
		m.pairCancel = nil
	}
	if m.client != nil {
		if m.client.IsConnected() && m.client.Store.ID != nil {
			_ = m.client.Logout(ctx)
		}
		m.client.Disconnect()
		m.client = nil
	}
	if m.sessionDB != nil {
		_ = m.sessionDB.Close()
		m.sessionDB = nil
	}
	for _, s := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(m.sessionDBPath + s)
	}
	m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "", nil, "", "", ""
	m.state, m.updatedAt = "disconnected", time.Now().Unix()
	return m.initLocked(ctx, restartQR)
}

func (m *Manager) Status() StatusSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var pngCopy []byte
	if len(m.qrPNG) > 0 {
		pngCopy = append([]byte(nil), m.qrPNG...)
	}
	snap := StatusSnapshot{
		State: m.state, QRCode: m.qrCode, QRPNG: pngCopy, QRASCII: m.qrASCII,
		PairingCode: m.pairingCode, LastError: m.lastError, UpdatedAt: m.updatedAt,
	}
	if m.client != nil {
		snap.Connected = m.client.IsConnected()
		if m.client.Store != nil && m.client.Store.ID != nil {
			snap.Paired = true
			snap.JID = m.client.Store.ID.ToNonAD().String()
			snap.Phone = m.client.Store.ID.User
			snap.PushName = m.client.Store.PushName
			if snap.Connected {
				snap.State, snap.QRCode, snap.QRPNG, snap.QRASCII = "connected", "", nil, ""
			}
		}
	}
	return snap
}

func (m *Manager) WaitForQR(ctx context.Context, timeout time.Duration) StatusSnapshot {
	deadline := time.Now().Add(timeout)
	for {
		snap := m.Status()
		if snap.Paired || len(snap.QRPNG) > 0 || snap.QRASCII != "" || snap.LastError != "" || time.Now().After(deadline) {
			return snap
		}
		select {
		case <-ctx.Done():
			return snap
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (m *Manager) SendText(ctx context.Context, chatJID, text, replyToID string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", fmt.Errorf("message text cannot be empty")
	}
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil || cli.Store == nil || cli.Store.ID == nil {
		return "", fmt.Errorf("whatsapp is not paired — call wa_pair first")
	}
	if !cli.IsConnected() {
		return "", fmt.Errorf("whatsapp daemon is disconnected")
	}
	target, err := parseTargetJID(m.db.ResolveLID(chatJID))
	if err != nil {
		return "", err
	}
	var waMsg *waE2E.Message
	if rt := strings.TrimSpace(replyToID); rt != "" {
		var orig *db.Message
		if m.db != nil {
			orig, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), rt)
		}
		waMsg = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(text),
				ContextInfo: buildReplyContextInfo(target, cli.Store.ID.ToNonAD(), rt, orig),
			},
		}
	} else {
		waMsg = &waE2E.Message{Conversation: proto.String(text)}
	}
	resp, err := cli.SendMessage(ctx, target, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "text", Body: text, ReplyToID: strings.TrimSpace(replyToID),
	})
	return resp.ID, nil
}

func (m *Manager) SendReaction(ctx context.Context, chatJID, targetMsgID, emoji string) (string, error) {
	targetMsgID = strings.TrimSpace(targetMsgID)
	emoji = strings.TrimSpace(emoji)
	if targetMsgID == "" {
		return "", fmt.Errorf("reply_to_id (target message id) is required when sending a reaction")
	}
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil || cli.Store == nil || cli.Store.ID == nil {
		return "", fmt.Errorf("whatsapp is not paired — call wa_pair first")
	}
	if !cli.IsConnected() {
		return "", fmt.Errorf("whatsapp daemon is disconnected")
	}
	target, err := parseTargetJID(m.db.ResolveLID(chatJID))
	if err != nil {
		return "", err
	}
	var orig *db.Message
	if m.db != nil {
		orig, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), targetMsgID)
	}
	sender := resolveReactionSender(target, cli.Store.ID.ToNonAD(), orig)
	msg := cli.BuildReaction(target, sender, targetMsgID, emoji)
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp reaction failed: %w", err)
	}
	return resp.ID, nil
}

// resolveReactionSender determines the target message's original sender JID for
// whatsmeow's BuildReaction/BuildMessageKey contract: own JID sets FromMe=true,
// while another sender's JID sets FromMe=false (and Participant in groups).
func resolveReactionSender(chat, ownJID types.JID, orig *db.Message) types.JID {
	if orig != nil {
		if orig.FromMe {
			return ownJID.ToNonAD()
		}
		if s := strings.TrimSpace(orig.SenderJID); s != "" {
			if parsed, err := types.ParseJID(s); err == nil && !parsed.IsEmpty() {
				return parsed.ToNonAD()
			}
		}
		if chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer {
			return chat.ToNonAD()
		}
	}
	// If the message isn't in local SQLite, default to the DM peer (or own JID for groups).
	if chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer {
		return chat.ToNonAD()
	}
	return ownJID.ToNonAD()
}

// buildReplyContextInfo populates ContextInfo with Participant (required for
// group quote-replies) and QuotedMessage preview when the original message is known.
func buildReplyContextInfo(chat, ownJID types.JID, replyToID string, orig *db.Message) *waE2E.ContextInfo {
	ci := &waE2E.ContextInfo{StanzaID: proto.String(replyToID)}
	if orig == nil {
		return ci
	}
	var participant string
	switch {
	case orig.FromMe:
		if !ownJID.IsEmpty() {
			participant = ownJID.ToNonAD().String()
		}
	case strings.TrimSpace(orig.SenderJID) != "":
		participant = strings.TrimSpace(orig.SenderJID)
	case chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer:
		participant = chat.ToNonAD().String()
	}
	if participant != "" {
		ci.Participant = proto.String(participant)
	}
	if quoted := firstNonEmpty(orig.Body, orig.MediaCaption); quoted != "" {
		ci.QuotedMessage = &waE2E.Message{Conversation: proto.String(quoted)}
	}
	return ci
}

func (m *Manager) DownloadMedia(ctx context.Context, chatJID, msgID string) (DownloadResult, error) {
	msgID = strings.TrimSpace(msgID)
	if msgID == "" {
		return DownloadResult{}, fmt.Errorf("message_id is required")
	}
	target, err := parseTargetJID(m.db.ResolveLID(chatJID))
	if err != nil {
		return DownloadResult{}, err
	}
	msg, err := m.db.GetMessage(ctx, target.ToNonAD().String(), msgID)
	if err != nil {
		return DownloadResult{}, err
	}
	if msg == nil {
		return DownloadResult{}, fmt.Errorf("message %q not found in chat %q", msgID, target.ToNonAD().String())
	}
	if strings.TrimSpace(msg.MediaMeta) == "" {
		return DownloadResult{}, fmt.Errorf("no downloadable media metadata stored for message %q (type=%s; older messages synced before media_meta support require a fresh HistorySync or new message)", msgID, msg.MsgType)
	}
	var meta mediaMeta
	if err := json.Unmarshal([]byte(msg.MediaMeta), &meta); err != nil {
		return DownloadResult{}, fmt.Errorf("corrupt media metadata: %w", err)
	}
	outPath := mediaFilePath(m.mediaDir, target.ToNonAD().String(), msg.ID, msg.MediaFilename, msg.MediaMime, msg.MsgType)
	if info, err := os.Stat(outPath); err == nil && info.Size() > 0 {
		return DownloadResult{
			FilePath: outPath, MimeType: msg.MediaMime, Filename: filepath.Base(outPath),
			MsgType: msg.MsgType, Caption: msg.MediaCaption, Bytes: int(info.Size()), Cached: true,
		}, nil
	}

	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil || cli.Store == nil || cli.Store.ID == nil {
		return DownloadResult{}, fmt.Errorf("whatsapp is not paired — call wa_pair first")
	}
	if !cli.IsConnected() {
		return DownloadResult{}, fmt.Errorf("whatsapp daemon is disconnected")
	}
	dl, err := buildDownloadable(meta)
	if err != nil {
		return DownloadResult{}, err
	}
	data, err := cli.Download(ctx, dl)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("whatsapp media download failed: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
		return DownloadResult{}, fmt.Errorf("create media dir: %w", err)
	}
	tmpPath := outPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		return DownloadResult{}, fmt.Errorf("write media file: %w", err)
	}
	if err := os.Rename(tmpPath, outPath); err != nil {
		_ = os.Remove(tmpPath)
		return DownloadResult{}, fmt.Errorf("save media file: %w", err)
	}
	return DownloadResult{
		FilePath: outPath, MimeType: msg.MediaMime, Filename: filepath.Base(outPath),
		MsgType: msg.MsgType, Caption: msg.MediaCaption, Bytes: len(data), Cached: false,
	}, nil
}

func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pairCancel != nil {
		m.pairCancel()
		m.pairCancel = nil
	}
	if m.client != nil {
		m.client.Disconnect()
		m.client = nil
	}
	if m.sessionDB != nil {
		_ = m.sessionDB.Close()
		m.sessionDB = nil
	}
}

func (m *Manager) handleEvent(rawEvt any) {
	ctx := context.Background()
	switch evt := rawEvt.(type) {
	case *events.Connected:
		m.mu.Lock()
		m.state, m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "connected", "", nil, "", "", ""
		m.updatedAt = time.Now().Unix()
		cli := m.client
		m.mu.Unlock()
		go m.syncGroups(cli)
		go m.syncContacts(cli)

	case *events.AppStateSyncComplete:
		m.mu.RLock()
		cli := m.client
		m.mu.RUnlock()
		go m.syncContacts(cli)

	case *events.Disconnected:
		m.mu.Lock()
		if m.state == "connected" {
			m.state = "disconnected"
		}
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.LoggedOut:
		m.logger.Printf("WhatsApp logged out (%s); resetting local session", evt.Reason)
		go func() {
			_ = m.ResetSession(context.Background(), false)
			m.mu.Lock()
			m.state = "logged_out"
			m.lastError = fmt.Sprintf("WhatsApp unlinked (%s) — call wa_pair to reconnect", evt.Reason)
			m.updatedAt = time.Now().Unix()
			m.mu.Unlock()
		}()

	case *events.Message:
		if msg, contact := m.parseEventMsg(ctx, evt); msg != nil {
			var b db.Batch
			if contact != nil {
				b.Contacts = append(b.Contacts, *contact)
			}
			b.Messages = append(b.Messages, *msg)
			_ = m.db.UpsertBatch(ctx, b)
		}

	case *events.HistorySync:
		m.ingestHistorySync(ctx, evt)

	case *events.PushName:
		if !evt.JID.IsEmpty() && evt.NewPushName != "" {
			jidStr := m.normalizeJID(ctx, evt.JID, nil)
			_ = m.db.UpsertContact(ctx, db.Contact{
				JID: jidStr, Phone: phoneOf(jidStr), PushName: evt.NewPushName,
			})
		}

	case *events.Contact:
		if !evt.JID.IsEmpty() && evt.Action != nil {
			jidStr := m.normalizeJID(ctx, evt.JID, nil)
			_ = m.db.UpsertContact(ctx, db.Contact{
				JID: jidStr, Phone: phoneOf(jidStr), FullName: evt.Action.GetFullName(),
			})
		}
	}
}

func (m *Manager) syncGroups(cli *whatsmeow.Client) {
	if cli == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	groups, err := cli.GetJoinedGroups(ctx)
	if err != nil {
		return
	}
	chats := make([]db.Chat, 0, len(groups))
	for _, g := range groups {
		if g != nil && !g.JID.IsEmpty() {
			chats = append(chats, db.Chat{
				JID: g.JID.ToNonAD().String(), Name: g.Name, IsGroup: true, UnreadCount: -1,
			})
		}
	}
	_ = m.db.UpsertChats(ctx, chats)
}

func (m *Manager) syncContacts(cli *whatsmeow.Client) {
	if cli == nil || cli.Store == nil || cli.Store.Contacts == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	all, err := cli.Store.Contacts.GetAllContacts(ctx)
	if err != nil || len(all) == 0 {
		return
	}
	contacts := make([]db.Contact, 0, len(all))
	for jid, info := range all {
		if jid.IsEmpty() {
			continue
		}
		full := firstNonEmpty(info.FullName, info.FirstName)
		if full == "" && info.PushName == "" && info.BusinessName == "" {
			continue
		}
		jidStr := m.normalizeJID(ctx, jid, nil)
		if jidStr == "" {
			continue
		}
		contacts = append(contacts, db.Contact{
			JID: jidStr, Phone: phoneOf(jidStr),
			FullName: full, PushName: info.PushName, BusinessName: info.BusinessName,
		})
	}
	if len(contacts) > 0 {
		_ = m.db.UpsertBatch(ctx, db.Batch{Contacts: contacts})
	}
}

func (m *Manager) ingestHistorySync(ctx context.Context, evt *events.HistorySync) {
	if evt == nil || evt.Data == nil {
		return
	}
	var batch db.Batch
	localLIDs := make(map[string]string)

	for _, mp := range evt.Data.GetPhoneNumberToLidMappings() {
		pn, lid := strings.TrimSpace(mp.GetPnJID()), strings.TrimSpace(mp.GetLidJID())
		if pn != "" && lid != "" {
			localLIDs[lid] = pn
			batch.LIDs = append(batch.LIDs, [2]string{lid, pn})
		}
	}
	for _, conv := range evt.Data.GetConversations() {
		if lid, pn := strings.TrimSpace(conv.GetLidJID()), strings.TrimSpace(conv.GetPnJID()); lid != "" && pn != "" {
			localLIDs[lid] = pn
			batch.LIDs = append(batch.LIDs, [2]string{lid, pn})
		}
	}
	for _, pn := range evt.Data.GetPushnames() {
		id, name := strings.TrimSpace(pn.GetID()), strings.TrimSpace(pn.GetPushname())
		if id == "" || name == "" {
			continue
		}
		resolved := resolveWithLocal(m.db, localLIDs, id)
		batch.Contacts = append(batch.Contacts, db.Contact{
			JID: resolved, Phone: phoneOf(resolved), PushName: name,
		})
	}

	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()

	for _, conv := range evt.Data.GetConversations() {
		rawID := strings.TrimSpace(conv.GetID())
		if rawID == "" || strings.HasSuffix(rawID, "@broadcast") || strings.HasSuffix(rawID, "@newsletter") {
			continue
		}
		chatJID, err := types.ParseJID(rawID)
		if err != nil {
			continue
		}
		resolvedChat := m.normalizeJID(ctx, chatJID, localLIDs)
		if resolvedChat == "" {
			continue
		}
		batch.Chats = append(batch.Chats, db.Chat{
			JID: resolvedChat, Name: firstNonEmpty(conv.GetDisplayName(), conv.GetName()),
			Phone: phoneOf(resolvedChat), LID: conv.GetLidJID(),
			IsGroup: chatJID.Server == types.GroupServer, UnreadCount: int(conv.GetUnreadCount()),
			Archived: conv.GetArchived(), LastMessageAt: int64(conv.GetLastMsgTimestamp()),
		})
		if cli == nil {
			continue
		}
		for _, hMsg := range conv.GetMessages() {
			if webMsg := hMsg.GetMessage(); webMsg != nil {
				if parsed, err := cli.ParseWebMessage(chatJID, webMsg); err == nil && parsed != nil {
					if msg, contact := m.parseEventMsgWithLIDs(ctx, parsed, localLIDs); msg != nil {
						if contact != nil {
							batch.Contacts = append(batch.Contacts, *contact)
						}
						batch.Messages = append(batch.Messages, *msg)
					}
				}
			}
		}
	}
	_ = m.db.UpsertBatch(ctx, batch)
}

func (m *Manager) parseEventMsg(ctx context.Context, evt *events.Message) (*db.Message, *db.Contact) {
	return m.parseEventMsgWithLIDs(ctx, evt, nil)
}

func (m *Manager) parseEventMsgWithLIDs(ctx context.Context, evt *events.Message, localLIDs map[string]string) (*db.Message, *db.Contact) {
	if evt == nil || evt.Message == nil || evt.Info.Chat.Server == types.BroadcastServer || evt.Info.Chat.Server == types.NewsletterServer {
		return nil, nil
	}
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, localLIDs)
	if chatJID == "" {
		return nil, nil
	}
	msgType, body, caption, mimeType, filename, mediaMetaJSON, replyTo, skip := extractContent(evt.Message)
	if skip {
		return nil, nil
	}
	var contact *db.Contact
	if evt.Info.PushName != "" && !evt.Info.IsFromMe && senderJID != "" {
		contact = &db.Contact{JID: senderJID, Phone: phoneOf(senderJID), PushName: evt.Info.PushName}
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
	return &db.Message{
		ChatJID: chatJID, ID: evt.Info.ID, SenderJID: senderJID, SenderName: senderName,
		FromMe: evt.Info.IsFromMe, Timestamp: ts, MsgType: msgType, Body: body,
		MediaCaption: caption, MediaMime: mimeType, MediaFilename: filename, MediaMeta: mediaMetaJSON, ReplyToID: replyTo,
	}, contact
}

func (m *Manager) normalizeJID(ctx context.Context, jid types.JID, localLIDs map[string]string) string {
	if jid.IsEmpty() {
		return ""
	}
	clean := jid.ToNonAD()
	if clean.Server == types.HiddenUserServer {
		s := clean.String()
		if pn := localLIDs[s]; pn != "" {
			return pn
		}
		m.mu.RLock()
		cli := m.client
		m.mu.RUnlock()
		if cli != nil && cli.Store != nil && cli.Store.LIDs != nil {
			if pn, err := cli.Store.LIDs.GetPNForLID(ctx, clean); err == nil && !pn.IsEmpty() {
				pnStr := pn.ToNonAD().String()
				_ = m.db.UpsertLID(ctx, s, pnStr)
				return pnStr
			}
		}
		return m.db.ResolveLID(s)
	}
	return clean.String()
}

func resolveWithLocal(database *db.DB, local map[string]string, jid string) string {
	if pn := local[jid]; pn != "" {
		return pn
	}
	return database.ResolveLID(jid)
}

type mediaMeta struct {
	DirectPath    string `json:"direct_path,omitempty"`
	MediaKey      []byte `json:"media_key,omitempty"`
	FileSHA256    []byte `json:"file_sha256,omitempty"`
	FileEncSHA256 []byte `json:"file_enc_sha256,omitempty"`
	FileLength    uint64 `json:"file_length,omitempty"`
	MediaType     string `json:"media_type,omitempty"`
}

func encodeMediaMeta(kind string, dl whatsmeow.DownloadableMessage, fileLen uint64) string {
	if dl == nil || strings.TrimSpace(dl.GetDirectPath()) == "" {
		return ""
	}
	b, err := json.Marshal(mediaMeta{
		DirectPath:    dl.GetDirectPath(),
		MediaKey:      dl.GetMediaKey(),
		FileSHA256:    dl.GetFileSHA256(),
		FileEncSHA256: dl.GetFileEncSHA256(),
		FileLength:    fileLen,
		MediaType:     kind,
	})
	if err != nil {
		return ""
	}
	return string(b)
}

func buildDownloadable(meta mediaMeta) (whatsmeow.DownloadableMessage, error) {
	if strings.TrimSpace(meta.DirectPath) == "" {
		return nil, fmt.Errorf("missing media direct_path")
	}
	switch meta.MediaType {
	case "image":
		return &waE2E.ImageMessage{
			DirectPath: proto.String(meta.DirectPath), MediaKey: meta.MediaKey,
			FileSHA256: meta.FileSHA256, FileEncSHA256: meta.FileEncSHA256, FileLength: proto.Uint64(meta.FileLength),
		}, nil
	case "video":
		return &waE2E.VideoMessage{
			DirectPath: proto.String(meta.DirectPath), MediaKey: meta.MediaKey,
			FileSHA256: meta.FileSHA256, FileEncSHA256: meta.FileEncSHA256, FileLength: proto.Uint64(meta.FileLength),
		}, nil
	case "audio", "voice_note":
		return &waE2E.AudioMessage{
			DirectPath: proto.String(meta.DirectPath), MediaKey: meta.MediaKey,
			FileSHA256: meta.FileSHA256, FileEncSHA256: meta.FileEncSHA256, FileLength: proto.Uint64(meta.FileLength),
		}, nil
	case "document":
		return &waE2E.DocumentMessage{
			DirectPath: proto.String(meta.DirectPath), MediaKey: meta.MediaKey,
			FileSHA256: meta.FileSHA256, FileEncSHA256: meta.FileEncSHA256, FileLength: proto.Uint64(meta.FileLength),
		}, nil
	case "sticker":
		return &waE2E.StickerMessage{
			DirectPath: proto.String(meta.DirectPath), MediaKey: meta.MediaKey,
			FileSHA256: meta.FileSHA256, FileEncSHA256: meta.FileEncSHA256, FileLength: proto.Uint64(meta.FileLength),
		}, nil
	default:
		return nil, fmt.Errorf("unsupported media_type %q", meta.MediaType)
	}
}

func mediaFilePath(baseDir, chatJID, msgID, filename, mimeType, msgType string) string {
	safeChat := sanitizeFileSegment(chatJID)
	safeID := sanitizeFileSegment(msgID)
	safeName := sanitizeFileSegment(filepath.Base(strings.TrimSpace(filename)))
	if safeName == "" || safeName == "." || safeName == "_" {
		ext := extensionForMedia(mimeType, msgType)
		safeName = safeID + ext
	} else {
		safeName = safeID + "_" + safeName
	}
	return filepath.Join(baseDir, safeChat, safeName)
}

func sanitizeFileSegment(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "._")
	if len(out) > 100 {
		out = out[:100]
	}
	return out
}

func extensionForMedia(mimeType, msgType string) string {
	clean := strings.TrimSpace(strings.Split(mimeType, ";")[0])
	switch strings.ToLower(clean) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "application/pdf":
		return ".pdf"
	case "audio/ogg":
		return ".ogg"
	case "audio/mpeg":
		return ".mp3"
	case "audio/mp4":
		return ".m4a"
	case "video/mp4":
		return ".mp4"
	}
	if clean != "" {
		if exts, err := mime.ExtensionsByType(clean); err == nil && len(exts) > 0 {
			return exts[0]
		}
	}
	switch msgType {
	case "image":
		return ".jpg"
	case "video":
		return ".mp4"
	case "voice_note", "audio":
		return ".ogg"
	case "sticker":
		return ".webp"
	default:
		return ".bin"
	}
}

func extractContent(msg *waE2E.Message) (msgType, body, caption, mimeType, filename, mediaMetaJSON, replyTo string, skip bool) {
	for _, inner := range []*waE2E.Message{
		msg.GetEphemeralMessage().GetMessage(),
		msg.GetViewOnceMessage().GetMessage(),
		msg.GetViewOnceMessageV2().GetMessage(),
		msg.GetDocumentWithCaptionMessage().GetMessage(),
		msg.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage(),
	} {
		if inner != nil {
			msg = inner
		}
	}
	switch {
	case msg.GetConversation() != "":
		return "text", msg.GetConversation(), "", "", "", "", "", false
	case msg.GetExtendedTextMessage() != nil:
		e := msg.GetExtendedTextMessage()
		return "text", e.GetText(), "", "", "", "", e.GetContextInfo().GetStanzaID(), false
	case msg.GetImageMessage() != nil:
		im := msg.GetImageMessage()
		return "image", "", im.GetCaption(), im.GetMimetype(), "", encodeMediaMeta("image", im, im.GetFileLength()), im.GetContextInfo().GetStanzaID(), false
	case msg.GetVideoMessage() != nil:
		vm := msg.GetVideoMessage()
		return "video", "", vm.GetCaption(), vm.GetMimetype(), "", encodeMediaMeta("video", vm, vm.GetFileLength()), vm.GetContextInfo().GetStanzaID(), false
	case msg.GetAudioMessage() != nil:
		am := msg.GetAudioMessage()
		t := "audio"
		if am.GetPTT() {
			t = "voice_note"
		}
		return t, fmt.Sprintf("[%s, %ds]", t, am.GetSeconds()), "", am.GetMimetype(), "", encodeMediaMeta(t, am, am.GetFileLength()), am.GetContextInfo().GetStanzaID(), false
	case msg.GetDocumentMessage() != nil:
		dm := msg.GetDocumentMessage()
		return "document", "", dm.GetCaption(), dm.GetMimetype(), firstNonEmpty(dm.GetFileName(), dm.GetTitle()), encodeMediaMeta("document", dm, dm.GetFileLength()), dm.GetContextInfo().GetStanzaID(), false
	case msg.GetLocationMessage() != nil:
		lm := msg.GetLocationMessage()
		return "location", fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(lm.GetName(), lm.GetAddress(), "pin"), lm.GetDegreesLatitude(), lm.GetDegreesLongitude()), "", "", "", "", "", false
	case msg.GetContactMessage() != nil:
		return "contact", fmt.Sprintf("[Contact: %s]", msg.GetContactMessage().GetDisplayName()), "", "", "", "", "", false
	case msg.GetPollCreationMessage() != nil:
		return "poll", fmt.Sprintf("[Poll: %s]", msg.GetPollCreationMessage().GetName()), "", "", "", "", "", false
	case msg.GetStickerMessage() != nil:
		sm := msg.GetStickerMessage()
		return "sticker", "[Sticker]", "", sm.GetMimetype(), "", encodeMediaMeta("sticker", sm, sm.GetFileLength()), "", false
	default:
		return "", "", "", "", "", "", "", true
	}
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
		return types.EmptyJID, fmt.Errorf("invalid recipient %q", raw)
	}
	return types.NewJID(digits, types.DefaultUserServer), nil
}

func cleanDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func phoneOf(jid string) string {
	if strings.HasSuffix(jid, "@s.whatsapp.net") {
		return strings.Split(jid, "@")[0]
	}
	return ""
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
