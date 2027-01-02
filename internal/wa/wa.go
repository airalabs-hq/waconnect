package wa

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/rotsch-repos/agentcaller"
	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/airalabs-hq/waconnect/internal/db"
)

// DefaultDeviceName is the Linked Devices label reported to WhatsApp on fresh pairing
// instead of whatsmeow's built-in "whatsmeow" default.
const DefaultDeviceName = "waconnect"

const maxDeviceNameRunes = 64

var devicePropsMu sync.Mutex

func init() {
	ConfigureDeviceProps("", "")
}

func cleanDeviceName(raw string) string {
	var b strings.Builder
	count := 0
	for _, r := range strings.TrimSpace(raw) {
		if unicode.IsControl(r) {
			continue
		}
		if count >= maxDeviceNameRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return strings.TrimSpace(b.String())
}

// ResolveDeviceName resolves the WhatsApp Linked Devices display name from an explicit
// value, WACONNECT_DEVICE_NAME, or DefaultDeviceName ("waconnect").
func ResolveDeviceName(explicit string) string {
	if s := cleanDeviceName(explicit); s != "" {
		return s
	}
	if s := cleanDeviceName(os.Getenv("WACONNECT_DEVICE_NAME")); s != "" {
		return s
	}
	return DefaultDeviceName
}

// ResolveDevicePlatform resolves the optional WhatsApp Linked Devices platform icon enum
// from an explicit value or WACONNECT_DEVICE_PLATFORM, defaulting to UNKNOWN (plain label).
func ResolveDevicePlatform(explicit string) waCompanionReg.DeviceProps_PlatformType {
	raw := strings.TrimSpace(explicit)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("WACONNECT_DEVICE_PLATFORM"))
	}
	if raw != "" {
		if id, ok := waCompanionReg.DeviceProps_PlatformType_value[strings.ToUpper(raw)]; ok {
			return waCompanionReg.DeviceProps_PlatformType(id)
		}
	}
	return waCompanionReg.DeviceProps_UNKNOWN
}

// ConfigureDeviceProps applies the Linked Devices label and platform type to whatsmeow's
// registration DeviceProps without altering UserAgent fingerprints or already-paired sessions.
func ConfigureDeviceProps(deviceName, platform string) (string, waCompanionReg.DeviceProps_PlatformType) {
	name := ResolveDeviceName(deviceName)
	plat := ResolveDevicePlatform(platform)
	devicePropsMu.Lock()
	store.DeviceProps.Os = proto.String(name)
	store.DeviceProps.PlatformType = plat.Enum()
	devicePropsMu.Unlock()
	return name, plat
}

type StatusSnapshot struct {
	State           string `json:"state"`
	Paired          bool   `json:"paired"`
	Connected       bool   `json:"connected"`
	JID             string `json:"jid,omitempty"`
	Phone           string `json:"phone,omitempty"`
	PushName        string `json:"push_name,omitempty"`
	QRCode          string `json:"qr_code,omitempty"`
	QRPNG           []byte `json:"-"`
	QRASCII         string `json:"qr_ascii,omitempty"`
	PairingCode     string `json:"pairing_code,omitempty"`
	LastError       string `json:"last_error,omitempty"`
	UpdatedAt       int64  `json:"updated_at"`
	PasskeyRequired bool   `json:"passkey_required,omitempty"`
	PasskeyMessage  string `json:"passkey_message,omitempty"`
	TimelockActive  bool   `json:"timelock_active,omitempty"`
	TimelockUntil   int64  `json:"timelock_until,omitempty"`
	TimelockType    string `json:"timelock_type,omitempty"`
	SyncingHistory  bool   `json:"syncing_history,omitempty"`
	HistoryProgress int    `json:"history_progress,omitempty"`
}

type ManageChatReq struct {
	Action      string
	ChatJID     string
	MessageID   string
	FromMe      bool
	SenderJID   string
	Duration    string // for mute (e.g. "8h", "7d", "forever") or disappearing ("off", "24h", "7d", "90d")
	Phones      []string
	Name        string // for privacy_set setting name, set_push_name, or label name
	Text        string // for set_about, privacy_set value, resolve_link URL/code, or label color
	Label       string // for label_edit / label_chat / label_message
	Enabled     *bool  // for label_chat / label_message (labeled=true/false) or label_edit (delete=false)
	FilePath    string // for set_profile_photo
	CallID      string // for call_reject
	Limit       int    // for contacts_list
	DeleteMedia bool   // for delete_chat / clear_chat / delete_for_me
	ResetInvite bool   // for contact_qr_link revoke
}

type ManageGroupReq struct {
	Action       string
	GroupJID     string
	SubgroupJID  string
	Name         string
	Description  string
	InviteLink   string
	FilePath     string
	Enabled      *bool
	Participants []string
	ResetInvite  bool
}

type ManageChannelReq struct {
	Action         string
	ChannelJID     string
	InviteLink     string
	Name           string
	Description    string
	Text           string
	FilePath       string
	MediaType      string
	ServerID       int
	BeforeServerID int
	MessageID      string
	Emoji          string
	Limit          int
}

// LiveEvent represents a real-time WhatsApp event emitted on /events SSE and optional webhooks.
type LiveEvent struct {
	Type       string `json:"type"`
	ChatJID    string `json:"chat_jid,omitempty"`
	ChatName   string `json:"chat_name,omitempty"`
	SenderJID  string `json:"sender_jid,omitempty"`
	SenderName string `json:"sender_name,omitempty"`
	FromMe     bool   `json:"from_me,omitempty"`
	MessageID  string `json:"message_id,omitempty"`
	MsgType    string `json:"msg_type,omitempty"`
	Body       string `json:"body,omitempty"`
	Timestamp  int64  `json:"timestamp"`
}

// EventSource is optionally implemented by wa.Controller to stream live events to SSE/webhooks.
type EventSource interface {
	SubscribeEvents() (<-chan LiveEvent, func())
	EmitEvent(ev LiveEvent)
}

type activeCall struct {
	CallID    string
	From      types.JID
	ChatJID   string
	CallerJID string
	Media     string
	StartedAt time.Time
}

type presenceState struct {
	Online    bool
	LastSeen  time.Time
	UpdatedAt time.Time
}

// Controller abstracts WhatsApp operations for the MCP server and tests.
type Controller interface {
	SendText(ctx context.Context, chatJID, text, replyToID string, mentions []string) (string, error)
	SendReaction(ctx context.Context, chatJID, targetMsgID, emoji string) (string, error)
	SendMedia(ctx context.Context, chatJID, filePath, caption, mediaType, replyToID string, viewOnce bool, mentions []string) (string, error)
	SendButtonReply(ctx context.Context, chatJID, replyToID, buttonID, buttonText string) (string, error)
	SendLocation(ctx context.Context, chatJID string, lat, lon float64, name, address, replyToID string) (string, error)
	SendContact(ctx context.Context, chatJID, contactName, contactPhone, contactOrg, replyToID string) (string, error)
	SendPoll(ctx context.Context, chatJID, question string, options []string, maxChoices int) (string, error)
	VotePoll(ctx context.Context, chatJID, pollMsgID string, options []string) (string, error)
	SendEvent(ctx context.Context, chatJID, name, description, startSpec, endSpec, joinLink string) (string, error)
	RespondEvent(ctx context.Context, chatJID, eventMsgID, response string) (string, error)
	ForwardMessage(ctx context.Context, fromChatJID, msgID, toChatJID, mediaDir string) (string, error)
	EditMessage(ctx context.Context, chatJID, msgID, newBody string, mentions []string) (string, error)
	RevokeMessage(ctx context.Context, chatJID, msgID string) (string, error)
	DownloadMedia(ctx context.Context, msg db.Message, destDir string) (string, []byte, error)
	DownloadStatusMedia(ctx context.Context, st db.StatusUpdate, destDir string) (string, []byte, error)
	DeleteStatus(ctx context.Context, statusID string) (string, error)
	GetStatusPrivacy(ctx context.Context) (string, error)
	ManageChat(ctx context.Context, req ManageChatReq) (string, error)
	ManageGroup(ctx context.Context, req ManageGroupReq) (string, error)
	ManageChannel(ctx context.Context, req ManageChannelReq) (string, error)
	ManageCall(ctx context.Context, req CallReq) (string, error)
	PostStatus(ctx context.Context, text, filePath, caption, mediaType string) (string, error)
	FetchOlderHistory(ctx context.Context, chatJID string, count int) (int, error)
	Status() StatusSnapshot
	RestartPairing(ctx context.Context) error
	PairWithPhone(ctx context.Context, phone string) (string, error)
	ResetSession(ctx context.Context, restartQR bool) error
	WaitForQR(ctx context.Context, timeout time.Duration) StatusSnapshot
}

// Manager owns the single whatsmeow Linked Device lifecycle and batched SQLite sync.
type Manager struct {
	sessionDBPath string
	db            *db.DB
	logger        *log.Logger

	mu                     sync.RWMutex
	deviceName             string
	devicePlatform         string
	proxyURL               string
	waLogLevel             string
	downloadsDir           string
	sessionDB              *sql.DB
	client                 *whatsmeow.Client
	voipClient             *agentcaller.Client
	voipMu                 sync.Mutex
	voipCalls              map[string]*voipCallState
	autoRecord             atomic.Bool
	state                  string
	pushName               string
	qrCode                 string
	qrPNG                  []byte
	qrASCII                string
	pairingCode            string
	lastError              string
	updatedAt              int64
	passkeyRequired        bool
	passkeyMessage         string
	timelockActive         bool
	timelockUntil          int64
	timelockType           string
	syncingHistory         bool
	historyProgress        int
	disconnectedSince      time.Time
	connectFailReason      events.ConnectFailureReason
	pairCancel             context.CancelFunc
	closed                 bool
	baseCtx                context.Context
	baseCancel             context.CancelFunc
	syncContactsRunning    atomic.Bool
	syncGroupsRunning      atomic.Bool
	appStateCatchUpRunning atomic.Bool
	appStateMu             sync.Mutex
	appStateResyncAt       map[appstate.WAPatchName]time.Time
	presenceLoopOnce       sync.Once
	reconnectLoopOnce      sync.Once
	reconnectRunning       atomic.Bool
	groupAddrModes         map[string]types.AddressingMode
	checkedPhones          map[string]time.Time
	activeCalls            map[string]activeCall
	histWaiters            map[chan struct{}]struct{}
	mediaRetryWaiters      map[string]*mediaRetryWaiter
	mediaRetryAt           map[string]time.Time
	evSubs                 map[chan LiveEvent]struct{}
	presences              map[string]presenceState
	presWaiters            map[string][]chan presenceState
}

func NewManager(sessionDBPath string, database *db.DB, logger *log.Logger) *Manager {
	if logger == nil {
		logger = log.Default()
	}
	bCtx, bCancel := context.WithCancel(context.Background())
	m := &Manager{
		sessionDBPath: sessionDBPath,
		db:            database,
		logger:        logger,
		state:         "disconnected",
		updatedAt:     time.Now().Unix(),
		baseCtx:       bCtx,
		baseCancel:    bCancel,
		activeCalls:   make(map[string]activeCall),
		voipCalls:     make(map[string]*voipCallState),
	}
	m.autoRecord.Store(true)
	return m
}

func (m *Manager) lifecycleCtx() context.Context {
	if m.baseCtx != nil {
		return m.baseCtx
	}
	return context.Background()
}

// SetDeviceIdentity sets the Linked Devices name and optional WhatsApp platform icon
// applied on fresh pairings. Existing paired sessions are unaffected.
func (m *Manager) SetDeviceIdentity(name, platform string) {
	m.mu.Lock()
	m.deviceName = strings.TrimSpace(name)
	m.devicePlatform = strings.TrimSpace(platform)
	m.mu.Unlock()
	ConfigureDeviceProps(name, platform)
}

// SetProxyURL validates and configures an outbound HTTP/HTTPS/SOCKS5/SOCKS5H proxy for
// WhatsApp WebSocket and media traffic. Pass "" to clear the proxy.
func (m *Manager) SetProxyURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed != "" {
		if _, err := validateProxyURL(trimmed); err != nil {
			return err
		}
	}
	m.mu.Lock()
	m.proxyURL = trimmed
	cli := m.client
	m.mu.Unlock()
	if cli != nil {
		if err := applyProxyToClient(cli, trimmed); err != nil {
			return fmt.Errorf("apply proxy %s: %w", maskProxyURL(trimmed), err)
		}
	}
	return nil
}

// SetWALogLevel sets the optional whatsmeow internal log level (OFF, ERROR, WARN, INFO, DEBUG).
// Defaults to OFF and routes through m.logger (never stdout, preserving MCP stdio framing).
func (m *Manager) SetWALogLevel(level string) {
	norm := normalizeWALogLevel(level)
	m.mu.Lock()
	m.waLogLevel = norm
	m.mu.Unlock()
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
	cli := m.client
	if cli.Store.ID == nil {
		m.state, m.lastError, m.updatedAt = "pairing", "", time.Now().Unix()
		if startQR {
			go m.connectAsync(cli, true)
		}
		return nil
	}
	m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "", nil, "", "", ""
	m.state, m.updatedAt, m.disconnectedSince, m.connectFailReason = "connecting", time.Now().Unix(), time.Now(), 0
	go m.connectAsync(cli, false)
	m.startReconnectWatchdog()
	return nil
}

// connectAsync dials WhatsApp in the background so the local HTTP/MCP server starts in <100ms
// while paired status is already known accurately from the local session store.
func (m *Manager) connectAsync(cli *whatsmeow.Client, startQR bool) {
	m.mu.Lock()
	if m.closed || m.client != cli {
		m.mu.Unlock()
		return
	}
	if startQR {
		m.mu.Unlock()
		if err := m.startQR(cli); err != nil {
			m.mu.Lock()
			if !m.closed && m.client == cli {
				m.state, m.lastError, m.updatedAt = "error", err.Error(), time.Now().Unix()
			}
			m.mu.Unlock()
		}
		return
	}
	m.mu.Unlock()

	if err := cli.Connect(); err != nil {
		m.mu.Lock()
		if !m.closed && m.client == cli {
			m.state, m.lastError, m.updatedAt = "error", err.Error(), time.Now().Unix()
			if m.disconnectedSince.IsZero() {
				m.disconnectedSince = time.Now()
			}
		}
		m.mu.Unlock()
	}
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
	db.ChmodSQLiteFiles(m.sessionDBPath)
	dev, err := container.GetFirstDevice(ctx)
	if err != nil {
		_ = sDB.Close()
		return fmt.Errorf("get device: %w", err)
	}
	ConfigureDeviceProps(m.deviceName, m.devicePlatform)
	waLogger := newManagerWALogger("WA", m.waLogLevel, m.logger)
	cli := whatsmeow.NewClient(dev, waLogger)
	cli.EnableAutoReconnect = true
	cli.InitialAutoReconnect = dev != nil && dev.ID != nil
	cli.UseRetryMessageStore = true
	cli.EmitAppStateEventsOnFullSync = true
	cli.AutoReconnectHook = m.makeAutoReconnectHook(cli)
	if m.proxyURL != "" {
		if err := applyProxyToClient(cli, m.proxyURL); err != nil {
			_ = sDB.Close()
			return fmt.Errorf("configure proxy %s: %w", maskProxyURL(m.proxyURL), err)
		}
	}
	cli.AddEventHandler(m.handleEvent)
	m.initVoIPLocked(cli)
	m.sessionDB, m.client = sDB, cli
	if dev != nil {
		m.pushName = dev.PushName
	}
	return nil
}

// startQR detaches any prior pairing channel, subscribes a fresh QR channel, and dials
// WhatsApp WITHOUT holding m.mu across blocking network I/O.
func (m *Manager) startQR(cli *whatsmeow.Client) error {
	if cli == nil {
		return fmt.Errorf("whatsapp client not initialized")
	}
	if cli.IsConnected() {
		cli.Disconnect()
	}
	pCtx, cancel := context.WithCancel(context.Background())
	m.mu.Lock()
	if m.closed || m.client != cli {
		m.mu.Unlock()
		cancel()
		return fmt.Errorf("whatsapp client changed")
	}
	if m.pairCancel != nil {
		m.pairCancel()
	}
	m.pairCancel = cancel
	m.mu.Unlock()

	qrChan, err := cli.GetQRChannel(pCtx)
	if err != nil {
		cancel()
		return fmt.Errorf("get QR channel: %w", err)
	}
	if err := cli.Connect(); err != nil {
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
	if m.client != nil && m.client.Store.ID != nil {
		uid := m.client.Store.ID.User
		m.mu.Unlock()
		return fmt.Errorf("already paired as %s", uid)
	}
	if m.state == "pairing" && m.pairCancel != nil {
		m.mu.Unlock()
		return nil
	}
	if m.client == nil {
		if err := m.openClientLocked(ctx); err != nil {
			m.mu.Unlock()
			return err
		}
		if m.client.Store != nil && m.client.Store.ID != nil {
			cli := m.client
			m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "", nil, "", "", ""
			m.passkeyRequired, m.passkeyMessage = false, ""
			m.state, m.updatedAt, m.disconnectedSince, m.connectFailReason = "connecting", time.Now().Unix(), time.Now(), 0
			m.mu.Unlock()
			go m.connectAsync(cli, false)
			m.startReconnectWatchdog()
			return nil
		}
	}
	m.pairingCode, m.lastError = "", ""
	m.passkeyRequired, m.passkeyMessage = false, ""
	cli := m.client
	m.mu.Unlock()
	return m.startQR(cli)
}

func pairClientDisplayName() string {
	switch runtime.GOOS {
	case "darwin":
		return "Chrome (macOS)"
	case "windows":
		return "Chrome (Windows)"
	default:
		return "Chrome (Linux)"
	}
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
	cli := m.client
	m.mu.Unlock()

	if !cli.IsConnected() {
		if err := m.startQR(cli); err != nil {
			return "", err
		}
	}

	// Wait for WebSocket readiness (50ms polling up to 2s) using a single Ticker.
	readyDeadline := time.Now().Add(2 * time.Second)
	if !cli.IsConnected() {
		tick := time.NewTicker(50 * time.Millisecond)
		for !cli.IsConnected() && time.Now().Before(readyDeadline) {
			select {
			case <-ctx.Done():
				tick.Stop()
				return "", ctx.Err()
			case <-tick.C:
			}
		}
		tick.Stop()
	}
	settle := time.NewTimer(150 * time.Millisecond)
	select {
	case <-ctx.Done():
		settle.Stop()
		return "", ctx.Err()
	case <-settle.C:
	}
	code, err := cli.PairPhone(ctx, digits, true, whatsmeow.PairClientChrome, pairClientDisplayName())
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
	m.closeAllVoIPCalls()
	m.mu.Lock()
	if m.pairCancel != nil {
		m.pairCancel()
		m.pairCancel = nil
	}
	oldCli := m.client
	oldVoIP := m.voipClient
	oldDB := m.sessionDB
	m.client = nil
	m.voipClient = nil
	m.sessionDB = nil
	m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError, m.pushName = "", nil, "", "", "", ""
	m.passkeyRequired, m.passkeyMessage = false, ""
	m.timelockActive, m.timelockUntil, m.timelockType = false, 0, ""
	m.syncingHistory, m.historyProgress = false, 0
	m.state, m.updatedAt = "disconnected", time.Now().Unix()
	m.mu.Unlock()

	// Detach incoming-call callback before Logout/Disconnect so no new calls spawn during teardown.
	if oldVoIP != nil {
		oldVoIP.OnIncomingCall(nil)
	}

	// Perform blocking Logout/Disconnect/Close OUTSIDE m.mu so readers never stall.
	if oldCli != nil {
		if oldCli.IsConnected() && oldCli.Store != nil && oldCli.Store.ID != nil {
			lCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = oldCli.Logout(lCtx)
			cancel()
		}
		oldCli.Disconnect()
	}
	// Sweep again after Disconnect in case an incoming call raced just before callback detachment.
	m.closeAllVoIPCalls()
	if oldDB != nil {
		_ = oldDB.Close()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(m.sessionDBPath + s)
	}
	return m.initLocked(ctx, restartQR)
}

func (m *Manager) Status() StatusSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var pngCopy []byte
	if len(m.qrPNG) > 0 {
		pngCopy = append([]byte(nil), m.qrPNG...)
	}
	timelockActive := m.timelockActive
	if timelockActive && m.timelockUntil > 0 && time.Now().Unix() >= m.timelockUntil {
		timelockActive = false
	}
	snap := StatusSnapshot{
		State: m.state, QRCode: m.qrCode, QRPNG: pngCopy, QRASCII: m.qrASCII,
		PairingCode: m.pairingCode, LastError: m.lastError, UpdatedAt: m.updatedAt,
		PasskeyRequired: m.passkeyRequired, PasskeyMessage: m.passkeyMessage,
		TimelockActive: timelockActive, TimelockUntil: m.timelockUntil, TimelockType: m.timelockType,
		SyncingHistory: m.syncingHistory, HistoryProgress: m.historyProgress,
	}
	if m.client != nil {
		snap.Connected = m.client.IsConnected()
		if m.client.Store != nil && m.client.Store.ID != nil {
			snap.Paired = true
			snap.JID = m.client.Store.ID.ToNonAD().String()
			snap.Phone = m.client.Store.ID.User
			snap.PushName = firstNonEmpty(m.pushName, m.client.Store.PushName)
			if snap.Connected {
				snap.State, snap.QRCode, snap.QRPNG, snap.QRASCII = "connected", "", nil, ""
			}
		}
	}
	return snap
}

func (m *Manager) WaitForQR(ctx context.Context, timeout time.Duration) StatusSnapshot {
	deadline := time.Now().Add(timeout)
	tick := time.NewTicker(150 * time.Millisecond)
	defer tick.Stop()
	for {
		snap := m.Status()
		if snap.Paired || len(snap.QRPNG) > 0 || snap.QRASCII != "" || snap.LastError != "" || time.Now().After(deadline) {
			return snap
		}
		select {
		case <-ctx.Done():
			return snap
		case <-tick.C:
		}
	}
}

func (m *Manager) SendText(ctx context.Context, chatJID, text, replyToID string, mentions []string) (string, error) {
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
	target, err := parseTargetJID(m.resolveLID(chatJID))
	if err != nil {
		return "", err
	}
	canonical := target.ToNonAD().String()
	if err := m.checkSendAllowed(chatJID, canonical); err != nil {
		return "", err
	}
	m.ensureRecipientLID(ctx, cli, target)
	var waMsg *waE2E.Message
	mentionJIDs, err := m.resolveMentionJIDs(ctx, cli, target, mergeMentions(mentions, text))
	if err != nil {
		return "", err
	}
	var origReply *db.Message
	ephemeralExp := uint32(0)
	if m.db != nil {
		ephemeralExp = m.db.ChatEphemeralExpiration(canonical)
	}
	if rt := strings.TrimSpace(replyToID); rt != "" || len(mentionJIDs) > 0 || ephemeralExp > 0 {
		var ci *waE2E.ContextInfo
		if rt != "" {
			if m.db != nil {
				origReply, _ = m.db.GetMessage(ctx, canonical, rt)
			}
			ci = m.buildReplyContextInfoForTarget(ctx, cli, target, rt, origReply)
		} else {
			ci = &waE2E.ContextInfo{}
		}
		if len(mentionJIDs) > 0 {
			ci.MentionedJID = mentionJIDs
		}
		ci = m.attachChatEphemeral(canonical, ci)
		extMsg := &waE2E.ExtendedTextMessage{
			Text:        proto.String(text),
			ContextInfo: ci,
		}
		if !isLinkPreviewDisabled(ctx) {
			if u := extractFirstURL(text); u != "" {
				if lp := fetchLinkPreviewDefault(ctx, u); lp != nil && lp.Title != "" {
					extMsg.MatchedText = proto.String(lp.MatchedText)
					extMsg.Title = proto.String(lp.Title)
					if lp.Description != "" {
						extMsg.Description = proto.String(lp.Description)
					}
					if len(lp.JPEGThumbnail) > 0 {
						extMsg.JPEGThumbnail = lp.JPEGThumbnail
					}
					extMsg.PreviewType = waE2E.ExtendedTextMessage_NONE.Enum()
				}
			}
		}
		waMsg = &waE2E.Message{ExtendedTextMessage: extMsg}
	} else {
		var lp *linkPreview
		if !isLinkPreviewDisabled(ctx) {
			if u := extractFirstURL(text); u != "" {
				lp = fetchLinkPreviewDefault(ctx, u)
			}
		}
		if lp != nil && lp.Title != "" {
			extMsg := &waE2E.ExtendedTextMessage{
				Text:        proto.String(text),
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
			waMsg = &waE2E.Message{ExtendedTextMessage: extMsg}
		} else {
			waMsg = &waE2E.Message{Conversation: proto.String(text)}
		}
	}
	resp, err := cli.SendMessage(ctx, target, waMsg)
	if err != nil {
		return "", fmt.Errorf("whatsapp send failed: %w", err)
	}
	ts := resp.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	rSender, rPreview := outgoingReplyMeta(origReply)
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID: target.ToNonAD().String(), ID: resp.ID,
		SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
		FromMe: true, Timestamp: ts, MsgType: "text", Body: text,
		ReplyToID: strings.TrimSpace(replyToID), ReplySender: rSender, ReplyPreview: rPreview,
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
	target, err := parseTargetJID(m.resolveLID(chatJID))
	if err != nil {
		return "", err
	}
	if err := m.checkSendAllowed(chatJID, target.ToNonAD().String()); err != nil {
		return "", err
	}
	var orig *db.Message
	if m.db != nil {
		orig, _ = m.db.GetMessage(ctx, target.ToNonAD().String(), targetMsgID)
	}
	sender := resolveReactionSender(target, cli.Store.ID.ToNonAD(), orig)
	sender = m.resolveGroupParticipantForTarget(ctx, cli, target, sender)
	msg := cli.BuildReaction(target, sender, targetMsgID, emoji)
	resp, err := cli.SendMessage(ctx, target, msg)
	if err != nil {
		return "", fmt.Errorf("whatsapp reaction failed: %w", err)
	}
	if m.db != nil {
		ts := resp.Timestamp.Unix()
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		_ = m.db.UpsertReaction(ctx, db.Reaction{
			ChatJID: target.ToNonAD().String(), TargetMsgID: targetMsgID,
			SenderJID: cli.Store.ID.ToNonAD().String(), SenderName: "Me",
			Emoji: emoji, Timestamp: ts,
		})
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
	quoted := firstNonEmpty(orig.Body, orig.MediaCaption, orig.MediaFilename)
	if quoted == "" && orig.MsgType != "" {
		quoted = "[" + orig.MsgType + "]"
	}
	if quoted != "" {
		ci.QuotedMessage = &waE2E.Message{Conversation: proto.String(quoted)}
	}
	return ci
}

// buildReplyContextInfoForTarget builds quote-reply ContextInfo and upgrades Participant
// to @lid when targeting a LID-addressed group.
func (m *Manager) buildReplyContextInfoForTarget(ctx context.Context, cli *whatsmeow.Client, target types.JID, replyToID string, orig *db.Message) *waE2E.ContextInfo {
	var ownJID types.JID
	if cli != nil && cli.Store != nil && cli.Store.ID != nil {
		ownJID = cli.Store.ID.ToNonAD()
	}
	ci := buildReplyContextInfo(target, ownJID, replyToID, orig)
	if ci != nil && ci.GetParticipant() != "" && target.Server == types.GroupServer {
		if pJID, err := types.ParseJID(ci.GetParticipant()); err == nil && !pJID.IsEmpty() {
			resolved := m.resolveGroupParticipantForTarget(ctx, cli, target, pJID)
			if !resolved.IsEmpty() {
				ci.Participant = proto.String(resolved.String())
			}
		}
	}
	return ci
}

func (m *Manager) Close() {
	m.closeAllVoIPCalls()
	m.mu.Lock()
	m.closed = true
	oldVoIP := m.voipClient
	oldCli := m.client
	oldDB := m.sessionDB
	m.voipClient = nil
	m.client = nil
	m.sessionDB = nil
	if m.baseCancel != nil {
		m.baseCancel()
	}
	if m.pairCancel != nil {
		m.pairCancel()
		m.pairCancel = nil
	}
	m.mu.Unlock()

	if oldVoIP != nil {
		oldVoIP.OnIncomingCall(nil)
	}
	if oldCli != nil {
		oldCli.Disconnect()
	}
	m.closeAllVoIPCalls()
	if oldDB != nil {
		_ = oldDB.Close()
	}
}

func (m *Manager) handleEvent(rawEvt any) {
	ctx := context.Background()
	switch evt := rawEvt.(type) {
	case *events.Connected:
		m.mu.Lock()
		m.state, m.qrCode, m.qrPNG, m.qrASCII, m.pairingCode, m.lastError = "connected", "", nil, "", "", ""
		m.passkeyRequired, m.passkeyMessage = false, ""
		m.disconnectedSince = time.Time{}
		m.connectFailReason = 0
		m.updatedAt = time.Now().Unix()
		cli := m.client
		m.mu.Unlock()
		if cli != nil {
			cli.AutoReconnectErrors = 0
		}
		go m.syncGroups(cli)
		go m.syncContacts(cli)
		go m.pulsePresence(cli)
		m.startPresenceKeepalive()
		m.startReconnectWatchdog()

	case *events.PairPasskeyRequest:
		msg := "WhatsApp requires passkey verification on your phone to complete linking — confirm on your phone or temporarily disable passkey requirement for linked devices, then retry pairing."
		m.logger.Printf("WhatsApp pairing requested passkey verification")
		m.mu.Lock()
		m.passkeyRequired = true
		m.passkeyMessage = msg
		m.lastError = msg
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.PairPasskeyConfirmation:
		msg := "WhatsApp passkey confirmation required on your phone to complete linking."
		if code := strings.TrimSpace(evt.Code); code != "" {
			msg = fmt.Sprintf("WhatsApp passkey confirmation code: %s — verify on your phone to complete linking.", code)
		}
		m.logger.Printf("WhatsApp pairing passkey confirmation requested")
		m.mu.Lock()
		m.passkeyRequired = true
		m.passkeyMessage = msg
		m.lastError = msg
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.PairPasskeyError:
		msg := "WhatsApp passkey verification failed"
		if evt.Error != nil {
			msg = fmt.Sprintf("WhatsApp passkey verification failed: %v", evt.Error)
		}
		m.logger.Printf("%s", msg)
		m.mu.Lock()
		m.passkeyRequired = true
		m.passkeyMessage = msg
		m.lastError = msg
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.PairError:
		msg := "WhatsApp pairing failed"
		if evt.Error != nil {
			msg = fmt.Sprintf("WhatsApp pairing failed: %v", evt.Error)
		}
		m.logger.Printf("%s", msg)
		m.mu.Lock()
		m.state = "error"
		m.lastError = msg
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.NotifyAccountReachoutTimelock:
		var until int64
		if !evt.TimeEnforcementEnds.IsZero() {
			until = evt.TimeEnforcementEnds.Unix()
		}
		tType := strings.TrimSpace(evt.EnforcementType)
		body := "WhatsApp reachout timelock cleared"
		if evt.IsActive {
			body = fmt.Sprintf("WhatsApp reachout timelock active (%s)", firstNonEmpty(tType, "reachout"))
			if until > 0 {
				body += fmt.Sprintf(" until %s", time.Unix(until, 0).UTC().Format(time.RFC3339))
			}
		}
		m.logger.Printf("%s", body)
		m.mu.Lock()
		m.timelockActive = evt.IsActive
		m.timelockUntil = until
		m.timelockType = tType
		if evt.IsActive {
			m.lastError = body
		}
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()
		m.EmitEvent(LiveEvent{
			Type:      "timelock",
			MsgType:   "system",
			Body:      body,
			Timestamp: time.Now().Unix(),
		})

	case *events.UndecryptableMessage:
		m.handleUndecryptableMessage(ctx, evt)

	case *events.AppStateSyncError:
		if evt != nil && !evt.FullSync && isAppStateDiverged(evt.Error) {
			m.mu.RLock()
			cli := m.client
			closed := m.closed
			m.mu.RUnlock()
			if !closed && cli != nil {
				go func(name appstate.WAPatchName, errStr string) {
					if err := m.resyncAppStateCollection(m.lifecycleCtx(), cli, name, errStr); err != nil && m.logger != nil {
						m.logger.Printf("app-state full resync for %s failed: %v", name, err)
					}
				}(evt.Name, evt.Error.Error())
			}
		}

	case *events.OfflineSyncPreview:
		if evt != nil && evt.Total > 0 {
			m.mu.Lock()
			m.syncingHistory = true
			m.updatedAt = time.Now().Unix()
			m.mu.Unlock()
		}

	case *events.OfflineSyncCompleted:
		m.mu.Lock()
		m.syncingHistory = false
		cli := m.client
		closed := m.closed
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()
		if !closed && cli != nil {
			go m.catchUpAppState(cli)
		}

	case *events.NewsletterLiveUpdate:
		m.handleNewsletterLiveUpdate(evt)

	case *events.MediaRetryError:
		m.handleMediaRetryError(evt)

	case *events.Disconnected:
		m.mu.Lock()
		if m.state == "connected" || m.state == "connecting" {
			m.state = "disconnected"
		}
		if m.disconnectedSince.IsZero() {
			m.disconnectedSince = time.Now()
		}
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.KeepAliveTimeout:
		m.mu.RLock()
		cli := m.client
		closed := m.closed
		state := m.state
		reason := m.connectFailReason
		m.mu.RUnlock()
		if !closed && cli != nil && cli.Store != nil && cli.Store.ID != nil && !isTerminalWAState(state, reason) {
			if evt.ErrorCount == 2 || (evt.ErrorCount > 2 && evt.ErrorCount%3 == 0) {
				m.logger.Printf("WhatsApp keepalive timed out (%d consecutive failures); resetting connection", evt.ErrorCount)
				go cli.ResetConnection()
			}
		}

	case *events.KeepAliveRestored:
		m.mu.Lock()
		if m.state == "disconnected" || m.state == "connected" {
			m.state = "connected"
			m.lastError = ""
			m.disconnectedSince = time.Time{}
			m.updatedAt = time.Now().Unix()
		}
		m.mu.Unlock()

	case *events.ClientOutdated:
		m.logger.Printf("WhatsApp rejected connection: client outdated (405) — local pairing preserved; upgrade waconnect")
		m.mu.Lock()
		m.state = "client_outdated"
		m.lastError = "WhatsApp client version outdated (405) — upgrade waconnect and restart; your pairing is preserved (do not reset)"
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.StreamReplaced:
		m.logger.Printf("WhatsApp stream replaced by another instance — local pairing preserved")
		m.mu.Lock()
		m.state = "stream_replaced"
		m.lastError = "WhatsApp session stream replaced by another daemon — stop duplicate instances and restart; your pairing is preserved"
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.TemporaryBan:
		m.logger.Printf("WhatsApp temporary ban (%s, expire=%s) — local pairing preserved", evt.Code, evt.Expire)
		m.mu.Lock()
		m.state = "temp_banned"
		m.lastError = fmt.Sprintf("WhatsApp temporary restriction (%s) — wait before reconnecting; your local session is preserved", evt.String())
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()

	case *events.ConnectFailure:
		m.logger.Printf("WhatsApp connect failure (%s) — local pairing preserved", evt.Reason)
		m.mu.Lock()
		m.state = "connect_failed"
		m.connectFailReason = evt.Reason
		if m.disconnectedSince.IsZero() {
			m.disconnectedSince = time.Now()
		}
		m.lastError = fmt.Sprintf("WhatsApp connect failed (%s) — your pairing is preserved; retry or upgrade waconnect", evt.Reason)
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
		if m.applyProtocolEvent(ctx, evt, nil) {
			return
		}
		if m.applyPinEvent(ctx, evt, nil) {
			return
		}
		if m.applyKeepEvent(ctx, evt, nil) {
			return
		}
		if m.applyReactionEvent(ctx, evt, nil) {
			return
		}
		if m.applyPollVoteEvent(ctx, evt, nil) {
			return
		}
		if m.applyEventResponseEvent(ctx, evt, nil) {
			return
		}
		if m.handleStatusEvent(ctx, evt) {
			return
		}
		if msg, contact := m.parseEventMsg(ctx, evt); msg != nil {
			b := db.Batch{IncrementUnread: true}
			if contact != nil {
				b.Contacts = append(b.Contacts, *contact)
			}
			b.Messages = append(b.Messages, *msg)
			if poll := extractPollMeta(msg.ChatJID, evt); poll != nil {
				b.Polls = append(b.Polls, *poll)
			}
			_ = m.db.UpsertBatch(ctx, b)
			m.EmitEvent(LiveEvent{
				Type:       "message",
				ChatJID:    msg.ChatJID,
				SenderJID:  msg.SenderJID,
				SenderName: msg.SenderName,
				FromMe:     msg.FromMe,
				MessageID:  msg.ID,
				MsgType:    msg.MsgType,
				Body:       firstNonEmpty(msg.Body, msg.MediaCaption, msg.MediaFilename),
				Timestamp:  msg.Timestamp,
			})
		}

	case *events.HistorySync:
		m.ingestHistorySync(ctx, evt)

	case *events.Receipt:
		m.recordAltLIDPair(ctx, evt.Sender, evt.SenderAlt, nil)
		m.recordAltLIDPair(ctx, evt.Chat, evt.RecipientAlt, nil)
		chatJID := m.normalizeJID(ctx, evt.Chat, nil)
		if chatJID != "" {
			if evt.Type == types.ReceiptTypeReadSelf || (evt.Type == types.ReceiptTypeRead && evt.IsFromMe) {
				_ = m.db.SetChatUnread(ctx, chatJID, 0)
			}
			if len(evt.MessageIDs) > 0 && !evt.IsFromMe {
				var st string
				switch evt.Type {
				case types.ReceiptTypeDelivered, types.ReceiptTypeSender:
					st = "delivered"
				case types.ReceiptTypeRead:
					st = "read"
				case types.ReceiptTypePlayed:
					st = "played"
				}
				if st != "" {
					ids := make([]string, len(evt.MessageIDs))
					for i, id := range evt.MessageIDs {
						ids[i] = string(id)
					}
					_ = m.db.UpdateReceiptStatus(ctx, chatJID, ids, st)
					if evt.Type != types.ReceiptTypeSender {
						readerJID := m.normalizeJID(ctx, evt.Sender, nil)
						if readerJID == "" && !evt.IsGroup {
							readerJID = chatJID
						}
						ownJID, ownLID := m.ownJIDStrings()
						if readerJID != "" && readerJID != ownJID && readerJID != ownLID {
							rTS := evt.Timestamp.Unix()
							if rTS <= 0 {
								rTS = time.Now().Unix()
							}
							_ = m.db.UpsertMessageReceipts(ctx, chatJID, ids, readerJID, "", st, rTS)
						}
					}
				}
			}
		}

	case *events.Star:
		if evt.Action != nil && m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.ChatJID, nil); chatJID != "" && evt.MessageID != "" {
				_ = m.db.SetMessageStarred(ctx, chatJID, evt.MessageID, evt.Action.GetStarred())
			}
		}

	case *events.Mute:
		if evt.Action != nil && m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				var until int64
				if evt.Action.GetMuted() {
					until = normalizeMuteEnd(evt.Action.GetMuteEndTimestamp())
					if until == 0 {
						until = -1
					}
				}
				_ = m.db.SetChatMuted(ctx, chatJID, until)
			}
		}

	case *events.Pin:
		if evt.Action != nil && m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.SetChatPinned(ctx, chatJID, evt.Action.GetPinned())
			}
		}

	case *events.Archive:
		if evt.Action != nil && m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.SetChatArchived(ctx, chatJID, evt.Action.GetArchived())
			}
		}

	case *events.DeleteChat:
		if m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.DeleteChatLocal(ctx, chatJID)
			}
		}

	case *events.ClearChat:
		if m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.ClearChatLocal(ctx, chatJID)
			}
		}

	case *events.MarkChatAsRead:
		if evt.Action != nil && m.db != nil {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				if evt.Action.GetRead() {
					_ = m.db.SetChatUnread(ctx, chatJID, 0)
				} else {
					_ = m.db.SetChatUnread(ctx, chatJID, 1)
				}
			}
		}

	case *events.DeleteForMe:
		if m.db != nil && evt.MessageID != "" {
			if chatJID := m.normalizeJID(ctx, evt.ChatJID, nil); chatJID != "" {
				_ = m.db.MarkMessageDeletedForMe(ctx, chatJID, evt.MessageID)
			}
		}

	case *events.BusinessName:
		if m.db != nil && !evt.JID.IsEmpty() && strings.TrimSpace(evt.NewBusinessName) != "" {
			jidStr := m.normalizeJID(ctx, evt.JID, nil)
			if jidStr != "" {
				_ = m.db.UpsertContact(ctx, db.Contact{
					JID: jidStr, Phone: phoneOf(jidStr), BusinessName: strings.TrimSpace(evt.NewBusinessName),
				})
			}
		}

	case *events.LabelEdit:
		if m.db != nil && evt.Action != nil && evt.LabelID != "" {
			_ = m.db.UpsertLabel(ctx, db.Label{
				ID: evt.LabelID, Name: evt.Action.GetName(), Color: evt.Action.GetColor(), Deleted: evt.Action.GetDeleted(),
			})
		}

	case *events.LabelAssociationChat:
		if m.db != nil && evt.Action != nil && evt.LabelID != "" {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.SetLabelAssociation(ctx, evt.LabelID, chatJID, "", evt.Action.GetLabeled())
			}
		}

	case *events.LabelAssociationMessage:
		if m.db != nil && evt.Action != nil && evt.LabelID != "" {
			if chatJID := m.normalizeJID(ctx, evt.JID, nil); chatJID != "" {
				_ = m.db.SetLabelAssociation(ctx, evt.LabelID, chatJID, evt.MessageID, evt.Action.GetLabeled())
			}
		}

	case *events.Presence:
		if !evt.From.IsEmpty() {
			jidStr := m.normalizeJID(ctx, evt.From, nil)
			if jidStr != "" {
				ps := presenceState{Online: !evt.Unavailable, LastSeen: evt.LastSeen, UpdatedAt: time.Now()}
				m.recordPresence(jidStr, ps)
			}
		}

	case *events.GroupInfo:
		if !evt.JID.IsEmpty() {
			gjid := evt.JID.ToNonAD().String()
			if evt.Name != nil && strings.TrimSpace(evt.Name.Name) != "" {
				_ = m.db.UpsertChats(ctx, []db.Chat{{
					JID: gjid, Name: strings.TrimSpace(evt.Name.Name), IsGroup: true, UnreadCount: -1,
				}})
			}
			if evt.Ephemeral != nil && m.db != nil {
				var secs uint32
				if evt.Ephemeral.IsEphemeral {
					secs = evt.Ephemeral.DisappearingTimer
				}
				_ = m.db.SetChatEphemeral(ctx, gjid, secs)
			}
		}

	case *events.JoinedGroup:
		if !evt.JID.IsEmpty() {
			_ = m.db.UpsertChats(ctx, []db.Chat{{
				JID: evt.JID.ToNonAD().String(), Name: strings.TrimSpace(evt.Name), IsGroup: true, UnreadCount: -1,
			}})
		}

	case *events.PushName:
		if !evt.JID.IsEmpty() && evt.NewPushName != "" {
			jidStr := m.normalizeJID(ctx, evt.JID, nil)
			_ = m.db.UpsertContact(ctx, db.Contact{
				JID: jidStr, Phone: phoneOf(jidStr), PushName: evt.NewPushName,
			})
		}

	case *events.Contact:
		if evt.FromFullSync {
			return
		}
		if !evt.JID.IsEmpty() {
			jidStr := m.normalizeJID(ctx, evt.JID, nil)
			fullName := ""
			if evt.Action != nil {
				fullName = firstNonEmpty(evt.Action.GetFullName(), evt.Action.GetFirstName())
			}
			if evt.Action == nil || fullName == "" {
				_ = m.db.DeleteContactLocal(ctx, jidStr)
			} else {
				_ = m.db.UpsertContact(ctx, db.Contact{
					JID: jidStr, Phone: phoneOf(jidStr), FullName: fullName,
				})
			}
		}

	case *events.MediaRetry:
		m.handleMediaRetry(ctx, evt)

	case *events.AppStateSyncComplete:
		m.mu.RLock()
		cli := m.client
		m.mu.RUnlock()
		go m.syncContacts(cli)

	case *events.CallOffer:
		m.handleCallOffer(ctx, evt)

	case *events.CallOfferNotice:
		m.handleCallOfferNotice(ctx, evt)

	case *events.CallTerminate:
		m.handleCallTerminate(ctx, evt)
	}
}

func (m *Manager) recordActiveCall(ac activeCall) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeCalls == nil {
		m.activeCalls = make(map[string]activeCall)
	}
	cutoff := time.Now().Add(-3 * time.Minute)
	for id, existing := range m.activeCalls {
		if existing.StartedAt.Before(cutoff) {
			delete(m.activeCalls, id)
		}
	}
	m.activeCalls[ac.CallID] = ac
}

func (m *Manager) popActiveCall(callID string) (activeCall, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeCalls == nil {
		return activeCall{}, false
	}
	ac, ok := m.activeCalls[callID]
	if ok {
		delete(m.activeCalls, callID)
	}
	return ac, ok
}

func (m *Manager) lookupActiveCall(chatJID, callID string) (activeCall, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.activeCalls == nil {
		return activeCall{}, false
	}
	if callID != "" {
		ac, ok := m.activeCalls[callID]
		return ac, ok
	}
	var latest activeCall
	found := false
	for _, ac := range m.activeCalls {
		if chatJID != "" && ac.ChatJID != chatJID && ac.CallerJID != chatJID {
			continue
		}
		if !found || ac.StartedAt.After(latest.StartedAt) {
			latest = ac
			found = true
		}
	}
	return latest, found
}

func (m *Manager) handleCallOffer(ctx context.Context, evt *events.CallOffer) {
	if evt == nil || strings.TrimSpace(evt.CallID) == "" {
		return
	}
	rawCaller := evt.From
	if !evt.CallCreatorAlt.IsEmpty() {
		rawCaller = evt.CallCreatorAlt
	} else if !evt.CallCreator.IsEmpty() {
		rawCaller = evt.CallCreator
	}
	chatRaw := rawCaller
	if !evt.GroupJID.IsEmpty() {
		chatRaw = evt.GroupJID
	}
	chatJID := m.normalizeJID(ctx, chatRaw, nil)
	callerJID := m.normalizeJID(ctx, rawCaller, nil)
	if chatJID == "" {
		return
	}
	media := "voice"
	if evt.Data != nil {
		for _, child := range evt.Data.GetChildren() {
			if child.Tag == "video" {
				media = "video"
				break
			}
		}
	}
	ts := evt.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	fromForReject := evt.From
	if fromForReject.IsEmpty() {
		fromForReject = rawCaller
	}
	m.recordActiveCall(activeCall{
		CallID:    evt.CallID,
		From:      fromForReject,
		ChatJID:   chatJID,
		CallerJID: callerJID,
		Media:     media,
		StartedAt: time.Unix(ts, 0),
	})
	if m.db != nil {
		_ = m.db.UpsertMessage(ctx, db.Message{
			ChatJID:    chatJID,
			ID:         "call_" + evt.CallID,
			SenderJID:  callerJID,
			SenderName: callerJID,
			FromMe:     false,
			Timestamp:  ts,
			MsgType:    "call",
			Body:       fmt.Sprintf("[Incoming %s call (call_id:%s)]", media, evt.CallID),
		})
	}
	m.EmitEvent(LiveEvent{
		Type: "call", ChatJID: chatJID, SenderJID: callerJID, MessageID: "call_" + evt.CallID,
		MsgType: "call", Body: fmt.Sprintf("[Incoming %s call (call_id:%s)]", media, evt.CallID), Timestamp: ts,
	})
}

func (m *Manager) handleCallOfferNotice(ctx context.Context, evt *events.CallOfferNotice) {
	if evt == nil || strings.TrimSpace(evt.CallID) == "" {
		return
	}
	rawCaller := evt.From
	if !evt.CallCreatorAlt.IsEmpty() {
		rawCaller = evt.CallCreatorAlt
	} else if !evt.CallCreator.IsEmpty() {
		rawCaller = evt.CallCreator
	}
	chatRaw := rawCaller
	if !evt.GroupJID.IsEmpty() {
		chatRaw = evt.GroupJID
	}
	chatJID := m.normalizeJID(ctx, chatRaw, nil)
	callerJID := m.normalizeJID(ctx, rawCaller, nil)
	if chatJID == "" {
		return
	}
	media := firstNonEmpty(strings.ToLower(evt.Media), "voice")
	kind := media + " call"
	if strings.EqualFold(evt.Type, "group") || !evt.GroupJID.IsEmpty() {
		kind = "group " + media + " call"
	}
	ts := evt.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	fromForReject := evt.From
	if fromForReject.IsEmpty() {
		fromForReject = rawCaller
	}
	m.recordActiveCall(activeCall{
		CallID:    evt.CallID,
		From:      fromForReject,
		ChatJID:   chatJID,
		CallerJID: callerJID,
		Media:     kind,
		StartedAt: time.Unix(ts, 0),
	})
	if m.db != nil {
		_ = m.db.UpsertMessage(ctx, db.Message{
			ChatJID:    chatJID,
			ID:         "call_" + evt.CallID,
			SenderJID:  callerJID,
			SenderName: callerJID,
			FromMe:     false,
			Timestamp:  ts,
			MsgType:    "call",
			Body:       fmt.Sprintf("[Incoming %s (call_id:%s)]", kind, evt.CallID),
		})
	}
	m.EmitEvent(LiveEvent{
		Type: "call", ChatJID: chatJID, SenderJID: callerJID, MessageID: "call_" + evt.CallID,
		MsgType: "call", Body: fmt.Sprintf("[Incoming %s (call_id:%s)]", kind, evt.CallID), Timestamp: ts,
	})
}

func (m *Manager) handleCallTerminate(ctx context.Context, evt *events.CallTerminate) {
	if evt == nil || strings.TrimSpace(evt.CallID) == "" {
		return
	}
	ac, hadActive := m.popActiveCall(evt.CallID)
	rawCaller := evt.From
	if !evt.CallCreatorAlt.IsEmpty() {
		rawCaller = evt.CallCreatorAlt
	} else if !evt.CallCreator.IsEmpty() {
		rawCaller = evt.CallCreator
	}
	chatJID := ac.ChatJID
	if chatJID == "" {
		chatRaw := rawCaller
		if !evt.GroupJID.IsEmpty() {
			chatRaw = evt.GroupJID
		}
		chatJID = m.normalizeJID(ctx, chatRaw, nil)
	}
	if chatJID == "" || m.db == nil {
		return
	}
	callerJID := ac.CallerJID
	if callerJID == "" {
		callerJID = m.normalizeJID(ctx, rawCaller, nil)
	}
	ts := evt.Timestamp.Unix()
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	mediaLabel := "call"
	if hadActive && ac.Media != "" {
		if strings.HasSuffix(ac.Media, "call") {
			mediaLabel = ac.Media
		} else {
			mediaLabel = ac.Media + " call"
		}
	}
	reason := strings.ToLower(strings.TrimSpace(evt.Reason))
	var body string
	switch reason {
	case "", "timeout":
		body = fmt.Sprintf("[Missed %s (call_id:%s)]", mediaLabel, evt.CallID)
	case "rejected":
		body = fmt.Sprintf("[Rejected %s (call_id:%s)]", mediaLabel, evt.CallID)
	default:
		body = fmt.Sprintf("[Ended %s (%s, call_id:%s)]", mediaLabel, reason, evt.CallID)
	}
	_ = m.db.UpsertMessage(ctx, db.Message{
		ChatJID:    chatJID,
		ID:         "call_" + evt.CallID,
		SenderJID:  callerJID,
		SenderName: callerJID,
		FromMe:     false,
		Timestamp:  ts,
		MsgType:    "call",
		Body:       body,
	})
	m.EmitEvent(LiveEvent{
		Type: "call", ChatJID: chatJID, SenderJID: callerJID, MessageID: "call_" + evt.CallID,
		MsgType: "call", Body: body, Timestamp: ts,
	})
}

// SubscribeEvents registers a non-blocking live event subscriber for SSE/webhooks.
func (m *Manager) SubscribeEvents() (<-chan LiveEvent, func()) {
	ch := make(chan LiveEvent, 64)
	m.mu.Lock()
	if m.evSubs == nil {
		m.evSubs = make(map[chan LiveEvent]struct{})
	}
	m.evSubs[ch] = struct{}{}
	m.mu.Unlock()
	unsub := func() {
		m.mu.Lock()
		delete(m.evSubs, ch)
		m.mu.Unlock()
	}
	return ch, unsub
}

// EmitEvent fans out a privacy-filtered, OTP-redacted live event to all active subscribers.
func (m *Manager) EmitEvent(ev LiveEvent) {
	if m.db != nil {
		if ev.ChatJID != "" {
			if m.db.IsBlocked(ev.ChatJID) || (ev.SenderJID != "" && m.db.IsExplicitlyBlocked(ev.SenderJID)) {
				return
			}
		} else if ev.SenderJID != "" && m.db.IsBlocked(ev.SenderJID) {
			return
		}
		if ev.ChatName == "" && ev.ChatJID != "" {
			if name := m.db.ChatName(ev.ChatJID); name != "" {
				ev.ChatName = name
			}
		}
	}
	ev.Body = db.RedactOTP(ev.Body)
	if ev.Timestamp <= 0 {
		ev.Timestamp = time.Now().Unix()
	}
	m.mu.RLock()
	for ch := range m.evSubs {
		select {
		case ch <- ev:
		default:
		}
	}
	m.mu.RUnlock()
}

func (m *Manager) ownJIDStrings() (ownJID, ownLID string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.client != nil && m.client.Store != nil {
		if m.client.Store.ID != nil {
			ownJID = m.client.Store.ID.ToNonAD().String()
		}
		if !m.client.Store.LID.IsEmpty() {
			ownLID = m.client.Store.LID.ToNonAD().String()
		}
	}
	return ownJID, ownLID
}

func (m *Manager) recordAltLIDPair(ctx context.Context, a, b types.JID, localLIDs map[string]string) {
	if a.IsEmpty() || b.IsEmpty() {
		return
	}
	ca, cb := a.ToNonAD(), b.ToNonAD()
	var lid, pn string
	switch {
	case ca.Server == types.HiddenUserServer && cb.Server == types.DefaultUserServer:
		lid, pn = ca.String(), cb.String()
	case cb.Server == types.HiddenUserServer && ca.Server == types.DefaultUserServer:
		lid, pn = cb.String(), ca.String()
	default:
		return
	}
	if localLIDs != nil {
		localLIDs[lid] = pn
	}
	if m.db != nil {
		_ = m.db.UpsertLID(ctx, lid, pn)
	}
}

func (m *Manager) handleUndecryptableMessage(ctx context.Context, evt *events.UndecryptableMessage) {
	if evt == nil || evt.Info.Chat.Server == types.BroadcastServer || evt.Info.Chat.Server == types.NewsletterServer {
		return
	}
	m.recordAltLIDPair(ctx, evt.Info.Sender, evt.Info.SenderAlt, nil)
	m.recordAltLIDPair(ctx, evt.Info.Chat, evt.Info.RecipientAlt, nil)
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, nil)
	msgID := strings.TrimSpace(evt.Info.ID)
	if chatJID == "" || msgID == "" || m.db == nil {
		return
	}
	// Never overwrite an already-decrypted message if a late undecryptable duplicate arrives.
	if existing, _ := m.db.GetMessage(ctx, chatJID, msgID); existing != nil && existing.MsgType != "undecryptable" {
		return
	}
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, nil)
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
	body := "[Message could not be decrypted — check your phone]"
	if evt.UnavailableType == events.UnavailableTypeViewOnce {
		body = "[View-once media — open on your phone]"
	}
	msg := db.Message{
		ChatJID:    chatJID,
		ID:         msgID,
		SenderJID:  senderJID,
		SenderName: senderName,
		FromMe:     evt.Info.IsFromMe,
		Timestamp:  ts,
		MsgType:    "undecryptable",
		Body:       body,
	}
	_ = m.db.UpsertBatch(ctx, db.Batch{
		IncrementUnread: true,
		Messages:        []db.Message{msg},
	})
	m.EmitEvent(LiveEvent{
		Type:       "message",
		ChatJID:    chatJID,
		SenderJID:  senderJID,
		SenderName: senderName,
		FromMe:     evt.Info.IsFromMe,
		MessageID:  msgID,
		MsgType:    "undecryptable",
		Body:       body,
		Timestamp:  ts,
	})
}

func (m *Manager) handleNewsletterLiveUpdate(evt *events.NewsletterLiveUpdate) {
	if evt == nil || evt.JID.IsEmpty() {
		return
	}
	chatJID := evt.JID.ToNonAD().String()
	if m.db != nil && m.db.IsBlocked(chatJID) {
		return
	}
	for _, nm := range evt.Messages {
		if nm == nil {
			continue
		}
		body := "[" + firstNonEmpty(nm.Type, "post") + "]"
		msgType := firstNonEmpty(nm.Type, "channel_post")
		if nm.Message != nil {
			mt, txt, capTxt, _, fname, _, _, skip := extractContent(nm.Message)
			if !skip {
				msgType = firstNonEmpty(mt, msgType)
				switch {
				case txt != "" && capTxt != "" && txt != capTxt:
					body = txt + " | " + capTxt
				default:
					body = firstNonEmpty(txt, capTxt, fname, "["+mt+"]")
				}
			}
		}
		ts := nm.Timestamp.Unix()
		if ts <= 0 && !evt.Time.IsZero() {
			ts = evt.Time.Unix()
		}
		if ts <= 0 {
			ts = time.Now().Unix()
		}
		msgID := strings.TrimSpace(string(nm.MessageID))
		if msgID == "" && nm.MessageServerID > 0 {
			msgID = strconv.Itoa(int(nm.MessageServerID))
		}
		m.EmitEvent(LiveEvent{
			Type:      "channel_post",
			ChatJID:   chatJID,
			MessageID: msgID,
			MsgType:   msgType,
			Body:      body,
			Timestamp: ts,
		})
	}
}

func (m *Manager) syncContacts(cli *whatsmeow.Client) {
	if cli == nil || cli.Store == nil || cli.Store.Contacts == nil {
		return
	}
	if !m.syncContactsRunning.CompareAndSwap(false, true) {
		return
	}
	defer m.syncContactsRunning.Store(false)
	ctx, cancel := context.WithTimeout(m.lifecycleCtx(), 20*time.Second)
	defer cancel()
	all, err := cli.Store.Contacts.GetAllContacts(ctx)
	if err != nil || len(all) == 0 {
		return
	}
	var batch db.Batch
	batch.Contacts = make([]db.Contact, 0, len(all))
	for jid, info := range all {
		if jid.IsEmpty() {
			continue
		}
		clean := jid.ToNonAD()
		resolved := clean.String()
		var lidStr string
		if clean.Server == types.HiddenUserServer {
			lidStr = resolved
			if cli.Store.LIDs != nil {
				if pn, err := cli.Store.LIDs.GetPNForLID(ctx, clean); err == nil && !pn.IsEmpty() {
					pnStr := pn.ToNonAD().String()
					batch.LIDs = append(batch.LIDs, [2]string{lidStr, pnStr})
					resolved = pnStr
				}
			}
			if resolved == lidStr {
				resolved = m.resolveLID(lidStr)
			}
		}
		batch.Contacts = append(batch.Contacts, db.Contact{
			JID:          resolved,
			Phone:        phoneOf(resolved),
			LID:          lidStr,
			FullName:     firstNonEmpty(info.FullName, info.FirstName),
			PushName:     info.PushName,
			BusinessName: info.BusinessName,
		})
	}
	_ = m.db.UpsertBatch(ctx, batch)
}

func (m *Manager) syncGroups(cli *whatsmeow.Client) {
	if cli == nil {
		return
	}
	if !m.syncGroupsRunning.CompareAndSwap(false, true) {
		return
	}
	defer m.syncGroupsRunning.Store(false)
	ctx, cancel := context.WithTimeout(m.lifecycleCtx(), 20*time.Second)
	defer cancel()
	groups, err := cli.GetJoinedGroups(ctx)
	if err != nil {
		return
	}
	batch := db.Batch{
		Chats: make([]db.Chat, 0, len(groups)),
	}
	for _, g := range groups {
		if g != nil && !g.JID.IsEmpty() {
			gjid := g.JID.ToNonAD().String()
			if g.AddressingMode != "" {
				m.setGroupAddressingMode(gjid, g.AddressingMode)
			}
			var exp uint32
			if g.IsEphemeral {
				exp = g.DisappearingTimer
			}
			batch.Chats = append(batch.Chats, db.Chat{
				JID: gjid, Name: g.Name, IsGroup: true, UnreadCount: -1, EphemeralExpiration: exp,
			})
			for _, p := range g.Participants {
				if !p.LID.IsEmpty() && !p.PhoneNumber.IsEmpty() {
					batch.LIDs = append(batch.LIDs, [2]string{p.LID.ToNonAD().String(), p.PhoneNumber.ToNonAD().String()})
				}
			}
		}
	}
	_ = m.db.UpsertBatch(ctx, batch)
}

func (m *Manager) ingestHistorySync(ctx context.Context, evt *events.HistorySync) {
	if evt == nil || evt.Data == nil {
		return
	}
	syncType := evt.Data.GetSyncType()
	prog := int(evt.Data.GetProgress())
	if syncType != waHistorySync.HistorySync_ON_DEMAND {
		m.mu.Lock()
		if prog > 0 && prog < 100 {
			m.syncingHistory = true
			m.historyProgress = prog
		} else if prog >= 100 {
			m.syncingHistory = false
			m.historyProgress = 100
		} else if syncType == waHistorySync.HistorySync_INITIAL_BOOTSTRAP ||
			syncType == waHistorySync.HistorySync_RECENT ||
			syncType == waHistorySync.HistorySync_FULL {
			if m.historyProgress < 100 {
				m.syncingHistory = true
			}
		}
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()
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

	var protoEvts []*events.Message
	var pinEvts []*events.Message
	var keepEvts []*events.Message
	var pollVoteEvts []*events.Message
	var eventRespEvts []*events.Message
	var standaloneReactions []db.Reaction
	var embeddedEventResps []db.EventResponse
	type ephUpdate struct {
		chatJID string
		secs    uint32
	}
	var ephUpdates []ephUpdate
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
		unread := -1
		if (conv.UnreadCount != nil || conv.MarkedAsUnread != nil) && syncType != waHistorySync.HistorySync_ON_DEMAND {
			unread = int(conv.GetUnreadCount())
			if conv.GetMarkedAsUnread() && unread == 0 {
				unread = 1
			}
		}
		chatName := firstNonEmpty(conv.GetDisplayName(), conv.GetName())
		if chatName == "" && resolvedChat == "0@s.whatsapp.net" {
			chatName = "WhatsApp"
		}
		lastMsgAt := max(int64(conv.GetLastMsgTimestamp()), int64(conv.GetConversationTimestamp()))
		if conv.EphemeralExpiration != nil {
			ephUpdates = append(ephUpdates, ephUpdate{chatJID: resolvedChat, secs: conv.GetEphemeralExpiration()})
		}
		archivedSet := conv.Archived != nil && syncType != waHistorySync.HistorySync_ON_DEMAND
		archived := false
		if archivedSet {
			archived = conv.GetArchived()
		}
		batch.Chats = append(batch.Chats, db.Chat{
			JID: resolvedChat, Name: chatName,
			Phone: phoneOf(resolvedChat), LID: conv.GetLidJID(),
			IsGroup: chatJID.Server == types.GroupServer, IsBusiness: conv.GetIsMarketingMessageThread(),
			UnreadCount: unread,
			Archived:    archived,
			ArchivedSet: archivedSet,
			Pinned:      conv.GetPinned() > 0, MutedUntil: normalizeMuteEnd(int64(conv.GetMuteEndTime())),
			EphemeralExpiration: conv.GetEphemeralExpiration(),
			LastMessageAt:       lastMsgAt,
		})
		if cli == nil {
			continue
		}
		for _, hMsg := range conv.GetMessages() {
			if webMsg := hMsg.GetMessage(); webMsg != nil {
				if parsed, err := cli.ParseWebMessage(chatJID, webMsg); err == nil && parsed != nil {
					if extractProtocolMessage(parsed.Message) != nil {
						protoEvts = append(protoEvts, parsed)
						continue
					}
					if extractPinInChatMessage(parsed.Message) != nil {
						pinEvts = append(pinEvts, parsed)
						continue
					}
					if extractKeepInChatMessage(parsed.Message) != nil {
						keepEvts = append(keepEvts, parsed)
						continue
					}
					if rx, ok := m.parseReactionEvent(ctx, parsed, localLIDs); ok {
						if rx.TargetMsgID != "" && rx.ChatJID != "" {
							standaloneReactions = append(standaloneReactions, rx)
						}
						continue
					}
					if extractPollUpdateMessage(parsed.Message) != nil {
						pollVoteEvts = append(pollVoteEvts, parsed)
						continue
					}
					if extractEncEventResponseMessage(parsed.Message) != nil {
						eventRespEvts = append(eventRespEvts, parsed)
						continue
					}
					if msg, contact := m.parseEventMsgWithLIDs(ctx, parsed, localLIDs); msg != nil {
						if contact != nil {
							batch.Contacts = append(batch.Contacts, *contact)
						}
						batch.Messages = append(batch.Messages, *msg)
						poll := extractPollMeta(msg.ChatJID, parsed)
						if poll != nil {
							batch.Polls = append(batch.Polls, *poll)
						}
						if embedded := m.extractHistoryEmbeddedReactions(ctx, msg.ChatJID, msg.ID, msg.Timestamp, webMsg.GetReactions(), localLIDs); len(embedded) > 0 {
							batch.Reactions = append(batch.Reactions, embedded...)
						}
						if pVotes := m.extractHistoryEmbeddedPollVotes(ctx, msg.ChatJID, msg.ID, msg.Timestamp, poll, webMsg.GetPollUpdates(), localLIDs); len(pVotes) > 0 {
							batch.PollVotes = append(batch.PollVotes, pVotes...)
						}
						if eResps := m.extractHistoryEmbeddedEventResponses(ctx, msg.ChatJID, msg.ID, msg.Timestamp, webMsg.GetEventResponses(), localLIDs); len(eResps) > 0 {
							embeddedEventResps = append(embeddedEventResps, eResps...)
						}
					}
				}
			}
		}
	}
	if len(standaloneReactions) > 0 {
		batch.Reactions = append(batch.Reactions, standaloneReactions...)
	}
	if callMsgs := m.extractHistoryCallLogs(ctx, evt.Data.GetCallLogRecords(), localLIDs); len(callMsgs) > 0 {
		batch.Messages = append(batch.Messages, callMsgs...)
	}
	type statusReceiptRec struct {
		statusID  string
		viewerJID string
		status    string
		ts        int64
	}
	var syncedStatuses []db.StatusUpdate
	var statusReceipts []statusReceiptRec
	if cli != nil {
		ownJID, ownLID := m.ownJIDStrings()
		for _, webMsg := range evt.Data.GetStatusV3Messages() {
			if webMsg == nil {
				continue
			}
			parsed, err := cli.ParseWebMessage(types.StatusBroadcastJID, webMsg)
			if err != nil || parsed == nil || parsed.Message == nil {
				continue
			}
			statusID := strings.TrimSpace(parsed.Info.ID)
			if statusID == "" {
				continue
			}
			m.recordAltLIDPair(ctx, parsed.Info.Sender, parsed.Info.SenderAlt, localLIDs)
			isVO := parsed.IsViewOnce || parsed.IsViewOnceV2 || parsed.IsViewOnceV2Extension || isViewOnceWrapped(parsed.RawMessage)
			msgType, body, caption, mime, _, _, media, skip := extractContentWithFlags(parsed.Message, isVO)
			ts := parsed.Info.Timestamp.Unix()
			if ts <= 0 {
				ts = time.Now().Unix()
			}
			if !skip {
				senderJID := m.normalizeJID(ctx, parsed.Info.Sender, localLIDs)
				if senderJID == "" && parsed.Info.IsFromMe {
					senderJID = ownJID
				}
				senderName := parsed.Info.PushName
				if parsed.Info.IsFromMe {
					senderName = "Me"
				} else if senderName == "" {
					senderName = senderJID
				}
				syncedStatuses = append(syncedStatuses, db.StatusUpdate{
					ID: statusID, SenderJID: senderJID, SenderName: senderName,
					FromMe: parsed.Info.IsFromMe, Timestamp: ts, MsgType: msgType,
					Body: body, MediaCaption: caption, MediaMime: mime,
					MediaDirectPath: media.directPath, MediaKey: media.mediaKey,
					MediaEncSHA256: media.encSHA256, MediaSHA256: media.fileSHA256,
					MediaFileLength: media.fileLength,
				})
			}
			if embedded := m.extractHistoryEmbeddedReactions(ctx, "status@broadcast", statusID, ts, webMsg.GetReactions(), localLIDs); len(embedded) > 0 {
				batch.Reactions = append(batch.Reactions, embedded...)
			}
			for _, ur := range webMsg.GetUserReceipt() {
				if ur == nil {
					continue
				}
				rawViewer := strings.TrimSpace(ur.GetUserJID())
				if rawViewer == "" {
					continue
				}
				vJID, pErr := types.ParseJID(rawViewer)
				if pErr != nil {
					continue
				}
				viewer := m.normalizeJID(ctx, vJID, localLIDs)
				if viewer == "" || viewer == ownJID || viewer == ownLID {
					continue
				}
				var st string
				var rTS int64
				if pTS := ur.GetPlayedTimestamp(); pTS > 0 {
					st, rTS = "played", pTS
				} else if rdTS := ur.GetReadTimestamp(); rdTS > 0 {
					st, rTS = "read", rdTS
				} else {
					continue
				}
				statusReceipts = append(statusReceipts, statusReceiptRec{
					statusID: statusID, viewerJID: viewer, status: st, ts: rTS,
				})
			}
		}
	}
	_ = m.db.UpsertBatch(ctx, batch)
	if m.db != nil {
		for _, st := range syncedStatuses {
			_ = m.db.UpsertStatus(ctx, st)
		}
		for _, sr := range statusReceipts {
			_ = m.db.UpsertMessageReceipts(ctx, "status@broadcast", []string{sr.statusID}, sr.viewerJID, "", sr.status, sr.ts)
		}
		for _, eu := range ephUpdates {
			_ = m.db.SetChatEphemeral(ctx, eu.chatJID, eu.secs)
		}
		for _, er := range embeddedEventResps {
			_ = m.db.UpsertEventResponse(ctx, er)
		}
	}
	for _, pe := range protoEvts {
		m.applyProtocolEvent(ctx, pe, localLIDs)
	}
	for _, pe := range pinEvts {
		m.applyPinEvent(ctx, pe, localLIDs)
	}
	for _, ke := range keepEvts {
		m.applyKeepEvent(ctx, ke, localLIDs)
	}
	for _, ve := range pollVoteEvts {
		m.applyPollVoteEvent(ctx, ve, localLIDs)
	}
	for _, er := range eventRespEvts {
		m.applyEventResponseEvent(ctx, er, localLIDs)
	}
	m.notifyHistorySyncWaiters()
}

func (m *Manager) registerHistoryWaiter() chan struct{} {
	ch := make(chan struct{}, 1)
	m.mu.Lock()
	if m.histWaiters == nil {
		m.histWaiters = make(map[chan struct{}]struct{})
	}
	m.histWaiters[ch] = struct{}{}
	m.mu.Unlock()
	return ch
}

func (m *Manager) unregisterHistoryWaiter(ch chan struct{}) {
	m.mu.Lock()
	delete(m.histWaiters, ch)
	m.mu.Unlock()
}

func (m *Manager) notifyHistorySyncWaiters() {
	m.mu.RLock()
	for ch := range m.histWaiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	m.mu.RUnlock()
}

func (m *Manager) parseEventMsg(ctx context.Context, evt *events.Message) (*db.Message, *db.Contact) {
	return m.parseEventMsgWithLIDs(ctx, evt, nil)
}

func (m *Manager) handleStatusEvent(ctx context.Context, evt *events.Message) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	if evt.Info.Chat.Server != types.BroadcastServer || evt.Info.Chat.User != "status" {
		return false
	}
	m.recordAltLIDPair(ctx, evt.Info.Sender, evt.Info.SenderAlt, nil)
	isVO := evt.IsViewOnce || evt.IsViewOnceV2 || evt.IsViewOnceV2Extension || isViewOnceWrapped(evt.RawMessage)
	msgType, body, caption, mime, _, _, media, skip := extractContentWithFlags(evt.Message, isVO)
	if skip || m.db == nil {
		return true
	}
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, nil)
	if senderJID == "" && evt.Info.IsFromMe {
		m.mu.RLock()
		if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
			senderJID = m.client.Store.ID.ToNonAD().String()
		}
		m.mu.RUnlock()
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
	_ = m.db.UpsertStatus(ctx, db.StatusUpdate{
		ID: evt.Info.ID, SenderJID: senderJID, SenderName: senderName,
		FromMe: evt.Info.IsFromMe, Timestamp: ts, MsgType: msgType,
		Body: body, MediaCaption: caption, MediaMime: mime,
		MediaDirectPath: media.directPath, MediaKey: media.mediaKey,
		MediaEncSHA256: media.encSHA256, MediaSHA256: media.fileSHA256,
		MediaFileLength: media.fileLength,
	})
	m.EmitEvent(LiveEvent{
		Type: "status", SenderJID: senderJID, SenderName: senderName, FromMe: evt.Info.IsFromMe,
		MessageID: evt.Info.ID, MsgType: msgType, Body: firstNonEmpty(body, caption), Timestamp: ts,
	})
	return true
}

func (m *Manager) parseEventMsgWithLIDs(ctx context.Context, evt *events.Message, localLIDs map[string]string) (*db.Message, *db.Contact) {
	if evt == nil || evt.Message == nil || evt.Info.Chat.Server == types.BroadcastServer || evt.Info.Chat.Server == types.NewsletterServer {
		return nil, nil
	}
	m.recordAltLIDPair(ctx, evt.Info.Sender, evt.Info.SenderAlt, localLIDs)
	m.recordAltLIDPair(ctx, evt.Info.Chat, evt.Info.RecipientAlt, localLIDs)
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, localLIDs)
	if chatJID == "" {
		return nil, nil
	}
	isVO := evt.IsViewOnce || evt.IsViewOnceV2 || evt.IsViewOnceV2Extension || isViewOnceWrapped(evt.RawMessage)
	msgType, body, caption, mime, filename, replyTo, media, skip := extractContentWithFlags(evt.Message, isVO)
	if skip && evt.Message.GetEncCommentMessage() != nil {
		m.mu.RLock()
		cli := m.client
		m.mu.RUnlock()
		if cli != nil {
			if dec, err := cli.DecryptComment(ctx, evt); err == nil && dec != nil {
				msgType, body, caption, mime, filename, replyTo, media, skip = extractContentWithFlags(dec, isVO)
				if !skip {
					if replyTo == "" {
						replyTo = evt.Message.GetEncCommentMessage().GetTargetMessageKey().GetID()
					}
					if msgType == "text" && body != "" && !strings.HasPrefix(body, "[Comment]") {
						body = "[Comment] " + body
					}
				}
			}
		}
	}
	if skip {
		return nil, nil
	}
	if ci := extractContextInfo(evt.Message); ci != nil {
		if exp := ci.GetExpiration(); exp > 0 && m.db != nil && m.db.ChatEphemeralExpiration(chatJID) != exp {
			_ = m.db.SetChatEphemeral(ctx, chatJID, exp)
		}
		if ci.GetIsForwarded() || ci.GetForwardingScore() > 0 {
			fwdTag := "[Forwarded]"
			if ci.GetForwardingScore() >= 5 {
				fwdTag = "[Forwarded many times]"
			}
			if body != "" {
				if !strings.HasPrefix(body, "[Forwarded") {
					body = fwdTag + " " + body
				}
			} else if msgType == "document" {
				body = fwdTag
			} else if msgType != "" && msgType != "text" {
				body = fwdTag + " [" + msgType + "]"
			}
		}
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
	var replySender, replyPreview string
	if replyTo != "" {
		rawParticipant, qPrev := extractQuotedFallback(evt.Message)
		replyPreview = qPrev
		if rawParticipant != "" {
			normP := rawParticipant
			if pJID, err := types.ParseJID(rawParticipant); err == nil && !pJID.IsEmpty() {
				if n := m.normalizeJID(ctx, pJID, localLIDs); n != "" {
					normP = n
				}
			} else {
				normP = resolveWithLocal(m.db, localLIDs, rawParticipant)
			}
			var ownJID string
			m.mu.RLock()
			if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
				ownJID = m.client.Store.ID.ToNonAD().String()
			}
			m.mu.RUnlock()
			switch {
			case ownJID != "" && normP == ownJID:
				replySender = "Me"
			case m.db != nil:
				if name := m.db.ChatName(normP); name != "" {
					replySender = name
				} else {
					replySender = normP
				}
			default:
				replySender = normP
			}
		}
	}
	return &db.Message{
		ChatJID: chatJID, ID: evt.Info.ID, SenderJID: senderJID, SenderName: senderName,
		FromMe: evt.Info.IsFromMe, Timestamp: ts, MsgType: msgType, Body: body,
		MediaCaption: caption, MediaMime: mime, MediaFilename: filename,
		MediaDirectPath: media.directPath, MediaKey: media.mediaKey,
		MediaEncSHA256: media.encSHA256, MediaSHA256: media.fileSHA256,
		MediaFileLength: media.fileLength, ReplyToID: replyTo,
		ReplySender: replySender, ReplyPreview: replyPreview,
		Edited: evt.IsEdit,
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
				if m.db != nil {
					_ = m.db.UpsertLID(ctx, s, pnStr)
				}
				return pnStr
			}
		}
		return m.resolveLID(s)
	}
	return clean.String()
}

func resolveWithLocal(database *db.DB, local map[string]string, jid string) string {
	if pn := local[jid]; pn != "" {
		return pn
	}
	if database == nil {
		return jid
	}
	return database.ResolveLID(jid)
}

type mediaMeta struct {
	directPath string
	mediaKey   []byte
	encSHA256  []byte
	fileSHA256 []byte
	fileLength uint64
}

func extractProtocolMessage(msg *waE2E.Message) *waE2E.ProtocolMessage {
	if msg == nil {
		return nil
	}
	if pm := msg.GetProtocolMessage(); pm != nil {
		return pm
	}
	if pm := msg.GetEditedMessage().GetMessage().GetProtocolMessage(); pm != nil {
		return pm
	}
	return nil
}

func extractReactionMessage(msg *waE2E.Message) *waE2E.ReactionMessage {
	if msg == nil {
		return nil
	}
	if rm := msg.GetReactionMessage(); rm != nil {
		return rm
	}
	if u := unwrapMessage(msg); u != nil {
		return u.GetReactionMessage()
	}
	return nil
}

// parseReactionEvent parses a live or synced reaction message (plain or encrypted).
// Returns (reaction, true) if evt was a reaction event (even if undecryptable/empty).
func (m *Manager) parseReactionEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) (db.Reaction, bool) {
	if evt == nil || evt.Message == nil {
		return db.Reaction{}, false
	}
	rm := extractReactionMessage(evt.Message)
	var targetID string
	if rm != nil {
		targetID = strings.TrimSpace(rm.GetKey().GetID())
	} else if enc := evt.Message.GetEncReactionMessage(); enc != nil {
		targetID = strings.TrimSpace(enc.GetTargetMessageKey().GetID())
		m.mu.RLock()
		cli := m.client
		m.mu.RUnlock()
		if cli != nil {
			if dec, err := cli.DecryptReaction(ctx, evt); err == nil && dec != nil {
				rm = dec
				if id := strings.TrimSpace(dec.GetKey().GetID()); id != "" {
					targetID = id
				}
			}
		}
		if rm == nil {
			return db.Reaction{}, true
		}
	} else {
		return db.Reaction{}, false
	}
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	if targetID == "" || chatJID == "" {
		return db.Reaction{}, true
	}
	senderJID := m.normalizeJID(ctx, evt.Info.Sender, localLIDs)
	if senderJID == "" && evt.Info.IsFromMe {
		m.mu.RLock()
		if m.client != nil && m.client.Store != nil && m.client.Store.ID != nil {
			senderJID = m.client.Store.ID.ToNonAD().String()
		}
		m.mu.RUnlock()
	}
	senderName := evt.Info.PushName
	if evt.Info.IsFromMe {
		senderName = "Me"
	}
	ts := rm.GetSenderTimestampMS() / 1000
	if ts <= 0 {
		ts = evt.Info.Timestamp.Unix()
	}
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	return db.Reaction{
		ChatJID: chatJID, TargetMsgID: targetID, SenderJID: senderJID,
		SenderName: senderName, Emoji: strings.TrimSpace(rm.GetText()), Timestamp: ts,
	}, true
}

// applyReactionEvent persists incoming/synced emoji reactions (and removals when emoji == "").
func (m *Manager) applyReactionEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	rx, ok := m.parseReactionEvent(ctx, evt, localLIDs)
	if !ok {
		return false
	}
	if rx.TargetMsgID == "" || rx.ChatJID == "" || m.db == nil {
		return true
	}
	_ = m.db.UpsertReaction(ctx, rx)
	if localLIDs == nil {
		m.EmitEvent(LiveEvent{
			Type: "reaction", ChatJID: rx.ChatJID, SenderJID: rx.SenderJID, SenderName: rx.SenderName,
			FromMe: evt.Info.IsFromMe, MessageID: rx.TargetMsgID, MsgType: "reaction",
			Body: rx.Emoji, Timestamp: rx.Timestamp,
		})
	}
	return true
}

// applyProtocolEvent handles live/synced message edits, revokes, and ephemeral setting updates
// in place so local SQLite stays consistent with WhatsApp.
func (m *Manager) applyProtocolEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	pm := extractProtocolMessage(evt.Message)
	if pm == nil {
		return false
	}
	m.recordAltLIDPair(ctx, evt.Info.Sender, evt.Info.SenderAlt, localLIDs)
	m.recordAltLIDPair(ctx, evt.Info.Chat, evt.Info.RecipientAlt, localLIDs)
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	if pm.GetType() == waE2E.ProtocolMessage_EPHEMERAL_SETTING {
		if chatJID != "" && m.db != nil {
			_ = m.db.SetChatEphemeral(ctx, chatJID, pm.GetEphemeralExpiration())
		}
		return true
	}
	targetID := strings.TrimSpace(pm.GetKey().GetID())
	if chatJID == "" || targetID == "" {
		return false
	}
	switch pm.GetType() {
	case waE2E.ProtocolMessage_REVOKE:
		if m.db != nil {
			_ = m.db.MarkMessageDeleted(ctx, chatJID, targetID)
		}
		if localLIDs == nil {
			ts := evt.Info.Timestamp.Unix()
			if ts <= 0 {
				ts = time.Now().Unix()
			}
			m.EmitEvent(LiveEvent{
				Type:       "revoke",
				ChatJID:    chatJID,
				SenderJID:  m.normalizeJID(ctx, evt.Info.Sender, nil),
				SenderName: evt.Info.PushName,
				FromMe:     evt.Info.IsFromMe,
				MessageID:  targetID,
				MsgType:    "deleted",
				Body:       "[deleted]",
				Timestamp:  ts,
			})
		}
		return true
	case waE2E.ProtocolMessage_MESSAGE_EDIT:
		if edited := pm.GetEditedMessage(); edited != nil {
			mt, body, caption, _, _, _, _, skip := extractContent(edited)
			if !skip && m.db != nil {
				var newText string
				shouldUpdate := false
				if mt != "text" {
					newText = caption
					shouldUpdate = true
				} else if text := firstNonEmpty(body, caption); text != "" {
					newText = text
					shouldUpdate = true
				}
				if shouldUpdate {
					_ = m.db.UpdateMessageBody(ctx, chatJID, targetID, newText)
					if localLIDs == nil {
						ts := evt.Info.Timestamp.Unix()
						if ts <= 0 {
							ts = time.Now().Unix()
						}
						m.EmitEvent(LiveEvent{
							Type:       "edit",
							ChatJID:    chatJID,
							SenderJID:  m.normalizeJID(ctx, evt.Info.Sender, nil),
							SenderName: evt.Info.PushName,
							FromMe:     evt.Info.IsFromMe,
							MessageID:  targetID,
							MsgType:    mt,
							Body:       newText,
							Timestamp:  ts,
						})
					}
				}
			}
		}
		return true
	default:
		return false
	}
}

func unwrapMessageOnce(msg *waE2E.Message) *waE2E.Message {
	if msg == nil {
		return nil
	}
	switch {
	case msg.GetEphemeralMessage().GetMessage() != nil:
		return msg.GetEphemeralMessage().GetMessage()
	case msg.GetViewOnceMessage().GetMessage() != nil:
		return msg.GetViewOnceMessage().GetMessage()
	case msg.GetViewOnceMessageV2().GetMessage() != nil:
		return msg.GetViewOnceMessageV2().GetMessage()
	case msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
		return msg.GetViewOnceMessageV2Extension().GetMessage()
	case msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
		return msg.GetDocumentWithCaptionMessage().GetMessage()
	case msg.GetPollCreationMessageV4().GetMessage() != nil:
		return msg.GetPollCreationMessageV4().GetMessage()
	case msg.GetPollCreationOptionImageMessage().GetMessage() != nil:
		return msg.GetPollCreationOptionImageMessage().GetMessage()
	case msg.GetDeviceSentMessage().GetMessage() != nil:
		return msg.GetDeviceSentMessage().GetMessage()
	case msg.GetAssociatedChildMessage().GetMessage() != nil:
		return msg.GetAssociatedChildMessage().GetMessage()
	case msg.GetGroupMentionedMessage().GetMessage() != nil:
		return msg.GetGroupMentionedMessage().GetMessage()
	case msg.GetLottieStickerMessage().GetMessage() != nil:
		return msg.GetLottieStickerMessage().GetMessage()
	case msg.GetBotInvokeMessage().GetMessage() != nil:
		return msg.GetBotInvokeMessage().GetMessage()
	case msg.GetBotForwardedMessage().GetMessage() != nil:
		return msg.GetBotForwardedMessage().GetMessage()
	case msg.GetBotTaskMessage().GetMessage() != nil:
		return msg.GetBotTaskMessage().GetMessage()
	case msg.GetSpoilerMessage().GetMessage() != nil:
		return msg.GetSpoilerMessage().GetMessage()
	case msg.GetLimitSharingMessage().GetMessage() != nil:
		return msg.GetLimitSharingMessage().GetMessage()
	case msg.GetQuestionMessage().GetMessage() != nil:
		return msg.GetQuestionMessage().GetMessage()
	case msg.GetQuestionReplyMessage().GetMessage() != nil:
		return msg.GetQuestionReplyMessage().GetMessage()
	case msg.GetEventCoverImage().GetMessage() != nil:
		return msg.GetEventCoverImage().GetMessage()
	case msg.GetGroupStatusMessage().GetMessage() != nil:
		return msg.GetGroupStatusMessage().GetMessage()
	case msg.GetGroupStatusMessageV2().GetMessage() != nil:
		return msg.GetGroupStatusMessageV2().GetMessage()
	case msg.GetAudioStickerMessage().GetMessage() != nil:
		return msg.GetAudioStickerMessage().GetMessage()
	case msg.GetAudioStickerPackMessage().GetMessage() != nil:
		return msg.GetAudioStickerPackMessage().GetMessage()
	case msg.GetStatusMentionMessage().GetMessage() != nil:
		return msg.GetStatusMentionMessage().GetMessage()
	case msg.GetStatusAddYours().GetMessage() != nil:
		return msg.GetStatusAddYours().GetMessage()
	case msg.GetGroupStatusMentionMessage().GetMessage() != nil:
		return msg.GetGroupStatusMentionMessage().GetMessage()
	case msg.GetNewsletterAdminProfileMessage().GetMessage() != nil:
		return msg.GetNewsletterAdminProfileMessage().GetMessage()
	case msg.GetNewsletterAdminProfileStatusMessage().GetMessage() != nil:
		return msg.GetNewsletterAdminProfileStatusMessage().GetMessage()
	case msg.GetNewsletterScheduledMessage().GetMessage() != nil:
		return msg.GetNewsletterScheduledMessage().GetMessage()
	case msg.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage() != nil:
		return msg.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage()
	default:
		return msg
	}
}

func unwrapMessage(msg *waE2E.Message) *waE2E.Message {
	for depth := 0; depth < 6 && msg != nil; depth++ {
		next := unwrapMessageOnce(msg)
		if next == msg {
			return msg
		}
		msg = next
	}
	return msg
}

func extractAssociationParentID(msg *waE2E.Message) string {
	cur := msg
	for depth := 0; depth < 6 && cur != nil; depth++ {
		if id := strings.TrimSpace(cur.GetMessageContextInfo().GetMessageAssociation().GetParentMessageKey().GetID()); id != "" {
			return id
		}
		next := unwrapMessageOnce(cur)
		if next == cur {
			break
		}
		cur = next
	}
	return ""
}

func firstPollMessage(msg *waE2E.Message) *waE2E.PollCreationMessage {
	for _, p := range []*waE2E.PollCreationMessage{
		msg.GetPollCreationMessage(),
		msg.GetPollCreationMessageV2(),
		msg.GetPollCreationMessageV3(),
		msg.GetPollCreationMessageV5(),
		msg.GetPollCreationMessageV6(),
	} {
		if p != nil {
			return p
		}
	}
	return nil
}

func extractPollUpdateMessage(msg *waE2E.Message) *waE2E.PollUpdateMessage {
	if msg == nil {
		return nil
	}
	if p := msg.GetPollUpdateMessage(); p != nil {
		return p
	}
	if u := unwrapMessage(msg); u != nil {
		return u.GetPollUpdateMessage()
	}
	return nil
}

func extractPollMeta(chatJID string, evt *events.Message) *db.Poll {
	if evt == nil || evt.Message == nil {
		return nil
	}
	pm := firstPollMessage(unwrapMessage(evt.Message))
	if pm == nil {
		return nil
	}
	opts := make([]string, 0, len(pm.GetOptions()))
	for _, o := range pm.GetOptions() {
		if n := strings.TrimSpace(o.GetOptionName()); n != "" {
			opts = append(opts, n)
		}
	}
	return &db.Poll{
		ChatJID:    chatJID,
		MsgID:      evt.Info.ID,
		Question:   strings.TrimSpace(pm.GetName()),
		Options:    opts,
		MaxChoices: int(pm.GetSelectableOptionsCount()),
		CreatorJID: evt.Info.Sender.ToNonAD().String(),
	}
}

func resolvePollVoteHashes(poll *db.Poll, hashes [][]byte) []string {
	if len(hashes) == 0 {
		return nil
	}
	var optionHashes [][]byte
	if poll != nil && len(poll.Options) > 0 {
		optionHashes = make([][]byte, len(poll.Options))
		for i, opt := range poll.Options {
			sum := sha256.Sum256([]byte(opt))
			optionHashes[i] = sum[:]
		}
	}
	out := make([]string, 0, len(hashes))
	for _, h := range hashes {
		if len(h) == 0 {
			continue
		}
		matched := ""
		for i, oh := range optionHashes {
			if bytes.Equal(h, oh) {
				matched = poll.Options[i]
				break
			}
		}
		if matched == "" {
			hexStr := hex.EncodeToString(h)
			if len(hexStr) > 8 {
				hexStr = hexStr[:8]
			}
			matched = "#" + hexStr
		}
		out = append(out, matched)
	}
	return out
}

// applyPollVoteEvent decrypts incoming/synced poll votes via whatsmeow and persists
// the voter's latest selection in SQLite for live poll tallies.
func (m *Manager) applyPollVoteEvent(ctx context.Context, evt *events.Message, localLIDs map[string]string) bool {
	if evt == nil || evt.Message == nil {
		return false
	}
	pu := extractPollUpdateMessage(evt.Message)
	if pu == nil {
		return false
	}
	pollMsgID := strings.TrimSpace(pu.GetPollCreationMessageKey().GetID())
	chatJID := m.normalizeJID(ctx, evt.Info.Chat, localLIDs)
	if pollMsgID == "" || chatJID == "" || m.db == nil {
		return true
	}
	m.mu.RLock()
	cli := m.client
	m.mu.RUnlock()
	if cli == nil {
		return true
	}
	vote, err := cli.DecryptPollVote(ctx, evt)
	if err != nil {
		return true
	}
	poll, _ := m.db.GetPoll(ctx, chatJID, pollMsgID)
	selected := resolvePollVoteHashes(poll, vote.GetSelectedOptions())
	voterJID := m.normalizeJID(ctx, evt.Info.Sender, localLIDs)
	if voterJID == "" && evt.Info.IsFromMe && cli.Store != nil && cli.Store.ID != nil {
		voterJID = cli.Store.ID.ToNonAD().String()
	}
	voterName := evt.Info.PushName
	if evt.Info.IsFromMe {
		voterName = "Me"
	}
	ts := pu.GetSenderTimestampMS() / 1000
	if ts <= 0 {
		ts = evt.Info.Timestamp.Unix()
	}
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_ = m.db.UpsertPollVote(ctx, db.PollVote{
		ChatJID:   chatJID,
		PollMsgID: pollMsgID,
		VoterJID:  voterJID,
		VoterName: voterName,
		Selected:  selected,
		UpdatedAt: ts,
	})
	if localLIDs == nil {
		m.EmitEvent(LiveEvent{
			Type: "poll_vote", ChatJID: chatJID, SenderJID: voterJID, SenderName: voterName,
			FromMe: evt.Info.IsFromMe, MessageID: pollMsgID, MsgType: "poll_vote",
			Body: strings.Join(selected, ", "), Timestamp: ts,
		})
	}
	return true
}

func isViewOnceWrapped(msg *waE2E.Message) bool {
	for depth := 0; depth < 6 && msg != nil; depth++ {
		if msg.GetViewOnceMessage().GetMessage() != nil ||
			msg.GetViewOnceMessageV2().GetMessage() != nil ||
			msg.GetViewOnceMessageV2Extension().GetMessage() != nil {
			return true
		}
		next := unwrapMessageOnce(msg)
		if next == msg {
			return false
		}
		msg = next
	}
	return false
}

func extractVCardPhone(vcard string) string {
	for _, rawLine := range strings.Split(vcard, "\n") {
		line := strings.TrimSpace(rawLine)
		upper := strings.ToUpper(line)
		if !strings.Contains(upper, "TEL") {
			continue
		}
		if idx := strings.Index(strings.ToLower(line), "waid="); idx != -1 {
			rest := line[idx+5:]
			if end := strings.IndexAny(rest, ":;"); end != -1 {
				rest = rest[:end]
			}
			if d := cleanDigits(rest); len(d) >= 7 {
				return "+" + d
			}
		}
		if idx := strings.Index(line, ":"); idx != -1 {
			if d := cleanDigits(line[idx+1:]); len(d) >= 7 {
				return "+" + d
			}
		}
	}
	return ""
}

func extractContent(msg *waE2E.Message) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, skip bool) {
	return extractContentWithFlags(msg, false)
}

func extractContentWithFlags(msg *waE2E.Message, forceViewOnce bool) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, skip bool) {
	viewOnce := forceViewOnce || isViewOnceWrapped(msg)
	assocParent := extractAssociationParentID(msg)
	msg = unwrapMessage(msg)
	if msg == nil {
		return "", "", "", "", "", "", mediaMeta{}, true
	}
	msgType, body, caption, mime, filename, replyTo, media, skip = extractUnwrappedContent(msg, viewOnce)
	if !skip && replyTo == "" && assocParent != "" {
		replyTo = assocParent
	}
	return msgType, body, caption, mime, filename, replyTo, media, skip
}

func extractUnwrappedContent(msg *waE2E.Message, viewOnce bool) (msgType, body, caption, mime, filename, replyTo string, media mediaMeta, skip bool) {
	switch {
	case msg.GetConversation() != "":
		return "text", msg.GetConversation(), "", "", "", "", mediaMeta{}, false
	case msg.GetExtendedTextMessage() != nil:
		e := msg.GetExtendedTextMessage()
		return "text", e.GetText(), "", "", "", e.GetContextInfo().GetStanzaID(), mediaMeta{}, false
	case msg.GetImageMessage() != nil:
		im := msg.GetImageMessage()
		b := ""
		if viewOnce || im.GetViewOnce() {
			b = "[view-once image]"
		}
		return "image", b, im.GetCaption(), defaultMediaMime(im.GetMimetype(), "image/jpeg"), "", im.GetContextInfo().GetStanzaID(),
			mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}, false
	case msg.GetInstantImageMessage() != nil:
		im := msg.GetInstantImageMessage()
		b := ""
		if viewOnce || im.GetViewOnce() {
			b = "[view-once image]"
		}
		return "image", b, im.GetCaption(), defaultMediaMime(im.GetMimetype(), "image/jpeg"), "", im.GetContextInfo().GetStanzaID(),
			mediaMeta{im.GetDirectPath(), im.GetMediaKey(), im.GetFileEncSHA256(), im.GetFileSHA256(), im.GetFileLength()}, false
	case msg.GetVideoMessage() != nil:
		vm := msg.GetVideoMessage()
		b := ""
		if viewOnce || vm.GetViewOnce() {
			b = "[view-once video]"
		}
		return "video", b, vm.GetCaption(), defaultMediaMime(vm.GetMimetype(), "video/mp4"), "", vm.GetContextInfo().GetStanzaID(),
			mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}, false
	case msg.GetInstantVideoMessage() != nil:
		vm := msg.GetInstantVideoMessage()
		b := ""
		if viewOnce || vm.GetViewOnce() {
			b = "[view-once video]"
		}
		return "video", b, vm.GetCaption(), defaultMediaMime(vm.GetMimetype(), "video/mp4"), "", vm.GetContextInfo().GetStanzaID(),
			mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}, false
	case msg.GetPtvMessage() != nil:
		vm := msg.GetPtvMessage()
		label := "video note"
		if viewOnce || vm.GetViewOnce() {
			label = "view-once video note"
		}
		b := "[" + label + "]"
		if sec := vm.GetSeconds(); sec > 0 {
			b = fmt.Sprintf("[%s, %ds]", label, sec)
		}
		return "video", b, vm.GetCaption(), defaultMediaMime(vm.GetMimetype(), "video/mp4"), "", vm.GetContextInfo().GetStanzaID(),
			mediaMeta{vm.GetDirectPath(), vm.GetMediaKey(), vm.GetFileEncSHA256(), vm.GetFileSHA256(), vm.GetFileLength()}, false
	case msg.GetAudioMessage() != nil:
		am := msg.GetAudioMessage()
		t := "audio"
		if am.GetPTT() {
			t = "voice_note"
		}
		prefix := t
		if viewOnce || am.GetViewOnce() {
			prefix = "view-once " + t
		}
		return t, fmt.Sprintf("[%s, %ds]", prefix, am.GetSeconds()), "", am.GetMimetype(), "", am.GetContextInfo().GetStanzaID(),
			mediaMeta{am.GetDirectPath(), am.GetMediaKey(), am.GetFileEncSHA256(), am.GetFileSHA256(), am.GetFileLength()}, false
	case msg.GetDocumentMessage() != nil:
		dm := msg.GetDocumentMessage()
		return "document", "", dm.GetCaption(), defaultMediaMime(dm.GetMimetype(), "application/octet-stream"), firstNonEmpty(dm.GetFileName(), dm.GetTitle()), dm.GetContextInfo().GetStanzaID(),
			mediaMeta{dm.GetDirectPath(), dm.GetMediaKey(), dm.GetFileEncSHA256(), dm.GetFileSHA256(), dm.GetFileLength()}, false
	case msg.GetLocationMessage() != nil:
		lm := msg.GetLocationMessage()
		return "location", fmt.Sprintf("[Location: %s (%.5f, %.5f)]", firstNonEmpty(lm.GetName(), lm.GetAddress(), "pin"), lm.GetDegreesLatitude(), lm.GetDegreesLongitude()), "", "", "", lm.GetContextInfo().GetStanzaID(), mediaMeta{}, false
	case msg.GetContactMessage() != nil:
		cm := msg.GetContactMessage()
		name := firstNonEmpty(cm.GetDisplayName(), "Contact")
		if phone := extractVCardPhone(cm.GetVcard()); phone != "" {
			return "contact", fmt.Sprintf("[Contact: %s (%s)]", name, phone), "", "", "", cm.GetContextInfo().GetStanzaID(), mediaMeta{}, false
		}
		return "contact", fmt.Sprintf("[Contact: %s]", name), "", "", "", cm.GetContextInfo().GetStanzaID(), mediaMeta{}, false
	case msg.GetContactsArrayMessage() != nil:
		ca := msg.GetContactsArrayMessage()
		entries := make([]string, 0, len(ca.GetContacts()))
		for _, c := range ca.GetContacts() {
			if c == nil {
				continue
			}
			n := strings.TrimSpace(c.GetDisplayName())
			p := extractVCardPhone(c.GetVcard())
			switch {
			case n != "" && p != "":
				entries = append(entries, fmt.Sprintf("%s (%s)", n, p))
			case n != "":
				entries = append(entries, n)
			case p != "":
				entries = append(entries, p)
			}
		}
		if len(entries) > 0 {
			return "contact", fmt.Sprintf("[Contacts: %s]", strings.Join(entries, ", ")), "", "", "", ca.GetContextInfo().GetStanzaID(), mediaMeta{}, false
		}
		return "contact", fmt.Sprintf("[Contacts: %s]", firstNonEmpty(ca.GetDisplayName(), "multiple")), "", "", "", ca.GetContextInfo().GetStanzaID(), mediaMeta{}, false
	case firstPollMessage(msg) != nil:
		pm := firstPollMessage(msg)
		opts := make([]string, 0, len(pm.GetOptions()))
		for _, o := range pm.GetOptions() {
			if n := strings.TrimSpace(o.GetOptionName()); n != "" {
				opts = append(opts, n)
			}
		}
		if len(opts) > 0 {
			return "poll", fmt.Sprintf("[Poll: %s (%s)]", pm.GetName(), strings.Join(opts, " / ")), "", "", "", pm.GetContextInfo().GetStanzaID(), mediaMeta{}, false
		}
		return "poll", fmt.Sprintf("[Poll: %s]", pm.GetName()), "", "", "", pm.GetContextInfo().GetStanzaID(), mediaMeta{}, false
	case msg.GetStickerMessage() != nil:
		sm := msg.GetStickerMessage()
		return "sticker", "[Sticker]", "", sm.GetMimetype(), "", sm.GetContextInfo().GetStanzaID(),
			mediaMeta{sm.GetDirectPath(), sm.GetMediaKey(), sm.GetFileEncSHA256(), sm.GetFileSHA256(), sm.GetFileLength()}, false
	default:
		if mt, b, capTxt, mi, fn, r2, mm, ok := extractRichContent(msg); ok {
			return mt, b, capTxt, mi, fn, r2, mm, false
		}
		if mt, b, ok := extractUnknownMessageFallback(msg); ok {
			return mt, b, "", "", "", "", mediaMeta{}, false
		}
		return "", "", "", "", "", "", mediaMeta{}, true
	}
}

func extractContextInfo(msg *waE2E.Message) *waE2E.ContextInfo {
	msg = unwrapMessage(msg)
	if msg == nil {
		return nil
	}
	switch {
	case msg.GetExtendedTextMessage() != nil:
		return msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetContextInfo()
	case msg.GetInstantImageMessage() != nil:
		return msg.GetInstantImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetContextInfo()
	case msg.GetInstantVideoMessage() != nil:
		return msg.GetInstantVideoMessage().GetContextInfo()
	case msg.GetPtvMessage() != nil:
		return msg.GetPtvMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		return msg.GetAudioMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetContextInfo()
	case msg.GetLocationMessage() != nil:
		return msg.GetLocationMessage().GetContextInfo()
	case msg.GetLiveLocationMessage() != nil:
		return msg.GetLiveLocationMessage().GetContextInfo()
	case msg.GetContactMessage() != nil:
		return msg.GetContactMessage().GetContextInfo()
	case msg.GetContactsArrayMessage() != nil:
		return msg.GetContactsArrayMessage().GetContextInfo()
	case firstPollMessage(msg) != nil:
		return firstPollMessage(msg).GetContextInfo()
	case msg.GetStickerMessage() != nil:
		return msg.GetStickerMessage().GetContextInfo()
	case msg.GetStickerPackMessage() != nil:
		return msg.GetStickerPackMessage().GetContextInfo()
	case msg.GetTemplateMessage() != nil:
		return msg.GetTemplateMessage().GetContextInfo()
	case msg.GetInteractiveMessage() != nil:
		return msg.GetInteractiveMessage().GetContextInfo()
	case msg.GetButtonsMessage() != nil:
		return msg.GetButtonsMessage().GetContextInfo()
	case msg.GetListMessage() != nil:
		return msg.GetListMessage().GetContextInfo()
	case msg.GetEventMessage() != nil:
		return msg.GetEventMessage().GetContextInfo()
	case msg.GetProductMessage() != nil:
		return msg.GetProductMessage().GetContextInfo()
	case msg.GetOrderMessage() != nil:
		return msg.GetOrderMessage().GetContextInfo()
	case msg.GetGroupInviteMessage() != nil:
		return msg.GetGroupInviteMessage().GetContextInfo()
	case msg.GetAlbumMessage() != nil:
		return msg.GetAlbumMessage().GetContextInfo()
	case msg.GetNewsletterAdminInviteMessage() != nil:
		return msg.GetNewsletterAdminInviteMessage().GetContextInfo()
	default:
		return nil
	}
}

// extractQuotedFallback reads the quoted participant JID and embedded QuotedMessage preview
// from ContextInfo so replies retain attribution & text even if the original message isn't synced locally.
func extractQuotedFallback(msg *waE2E.Message) (participant, preview string) {
	ci := extractContextInfo(msg)
	if ci == nil {
		return "", ""
	}
	participant = strings.TrimSpace(ci.GetParticipant())
	qm := ci.GetQuotedMessage()
	if qm == nil {
		return participant, ""
	}
	mt, body, capTxt, _, fn, _, _, skip := extractContent(qm)
	if skip {
		return participant, ""
	}
	var text string
	switch {
	case mt == "document" && fn != "":
		text = "[document: " + fn + "]"
		if capTxt != "" {
			text += " " + capTxt
		}
	case body != "":
		text = body
		if capTxt != "" {
			text += " " + capTxt
		}
	case capTxt != "":
		text = capTxt
	case fn != "":
		text = fn
	case mt != "":
		text = "[" + mt + "]"
	}
	text = strings.ReplaceAll(strings.TrimSpace(text), "\n", " ")
	runes := []rune(text)
	if len(runes) > 120 {
		text = string(runes[:120]) + "..."
	}
	return participant, text
}

func normalizeMuteEnd(raw int64) int64 {
	if raw < 0 {
		return -1
	}
	if raw == 0 {
		return 0
	}
	if raw > 1_000_000_000_000 {
		return raw / 1000
	}
	return raw
}

func (m *Manager) recordPresence(jid string, ps presenceState) {
	m.mu.Lock()
	if m.presences == nil {
		m.presences = make(map[string]presenceState)
	}
	if len(m.presences) > 1000 {
		cutoff := time.Now().Add(-10 * time.Minute)
		for k, v := range m.presences {
			if v.UpdatedAt.Before(cutoff) {
				delete(m.presences, k)
			}
		}
		for len(m.presences) > 1000 {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range m.presences {
				if oldestKey == "" || v.UpdatedAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = v.UpdatedAt
				}
			}
			if oldestKey == "" {
				break
			}
			delete(m.presences, oldestKey)
		}
	}
	m.presences[jid] = ps
	waiters := m.presWaiters[jid]
	delete(m.presWaiters, jid)
	m.mu.Unlock()
	for _, ch := range waiters {
		select {
		case ch <- ps:
		default:
		}
	}
}

func (m *Manager) waitPresence(jid string) (chan presenceState, func()) {
	ch := make(chan presenceState, 1)
	m.mu.Lock()
	if m.presWaiters == nil {
		m.presWaiters = make(map[string][]chan presenceState)
	}
	m.presWaiters[jid] = append(m.presWaiters[jid], ch)
	m.mu.Unlock()
	cancel := func() {
		m.mu.Lock()
		list := m.presWaiters[jid]
		for i, c := range list {
			if c == ch {
				m.presWaiters[jid] = append(list[:i], list[i+1:]...)
				break
			}
		}
		m.mu.Unlock()
	}
	return ch, cancel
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
		user := strings.Split(jid, "@")[0]
		if user == "" || user == "0" {
			return ""
		}
		return user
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
