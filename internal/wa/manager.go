package wa

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	_ "modernc.org/sqlite"

	"github.com/airalabs-hq/waconnect/internal/store"
)

// StatusSnapshot is a JSON-serializable view of the WhatsApp connection state.
type StatusSnapshot struct {
	State       string `json:"state"` // disconnected, pairing, connected, logged_out, error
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

// Controller abstracts WhatsApp operations across the MCP server and HTTP control plane.
type Controller interface {
	SendText(ctx context.Context, chatJID, text, replyToID string) (string, error)
	Status() StatusSnapshot
	RestartPairing(ctx context.Context) error
	PairWithPhone(ctx context.Context, phone string) (string, error)
	ResetSession(ctx context.Context, restartQR bool) error
	WaitForQR(ctx context.Context, timeout time.Duration) StatusSnapshot
}

// Manager owns the single whatsmeow Linked Device lifecycle and local sync.
type Manager struct {
	sessionDBPath string
	appStore      *store.Store
	logger        *log.Logger

	mu          sync.RWMutex
	sessionDB   *sql.DB
	container   *sqlstore.Container
	client      *whatsmeow.Client
	state       string
	qrCode      string
	qrPNG       []byte
	qrASCII     string
	pairingCode string
	lastError   string
	updatedAt   int64
	pairCancel  context.CancelFunc
	stopCh      chan struct{}
}

func NewManager(sessionDBPath string, appStore *store.Store, logger *log.Logger) *Manager {
	if logger == nil {
		logger = log.Default()
	}
	return &Manager{
		sessionDBPath: sessionDBPath,
		appStore:      appStore,
		logger:        logger,
		state:         "disconnected",
		updatedAt:     time.Now().Unix(),
		stopCh:        make(chan struct{}),
	}
}

// Start opens the whatsmeow SQLite session store and either reconnects an existing linked device
// or starts a QR pairing session.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.initAndConnectLocked(ctx, true)
}

func (m *Manager) initAndConnectLocked(ctx context.Context, startQRIfUnpaired bool) error {
	if err := m.openClientLocked(ctx); err != nil {
		m.state = "error"
		m.lastError = err.Error()
		m.updatedAt = time.Now().Unix()
		return err
	}

	if m.client.Store.ID == nil {
		m.state = "pairing"
		m.lastError = ""
		m.updatedAt = time.Now().Unix()
		if startQRIfUnpaired {
			return m.startQRFlowLocked()
		}
		return nil
	}

	m.qrCode = ""
	m.qrPNG = nil
	m.qrASCII = ""
	m.pairingCode = ""
	m.lastError = ""
	if err := m.client.Connect(); err != nil {
		m.state = "error"
		m.lastError = err.Error()
		m.updatedAt = time.Now().Unix()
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

	dsn := store.SQLiteDSN(m.sessionDBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("open session sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("upgrade whatsmeow session store: %w", err)
	}

	deviceStore, err := container.GetFirstDevice(ctx)
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("get whatsmeow device: %w", err)
	}

	client := whatsmeow.NewClient(deviceStore, waLog.Noop)
	client.AddEventHandler(m.handleEvent)

	m.sessionDB = db
	m.container = container
	m.client = client
	return nil
}

func (m *Manager) startQRFlowLocked() error {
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

	pairCtx, cancel := context.WithCancel(context.Background())
	m.pairCancel = cancel

	qrChan, err := m.client.GetQRChannel(pairCtx)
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
				m.state = "pairing"
				m.qrCode = item.Code
				m.lastError = ""
				if qr, err := qrcode.New(item.Code, qrcode.Medium); err == nil {
					if png, err := qr.PNG(280); err == nil {
						m.qrPNG = png
					}
					m.qrASCII = qr.ToSmallString(false)
				}
				m.updatedAt = time.Now().Unix()
			case "success":
				m.state = "connected"
				m.qrCode = ""
				m.qrPNG = nil
				m.qrASCII = ""
				m.pairingCode = ""
				m.lastError = ""
				m.updatedAt = time.Now().Unix()
			case "timeout":
				m.state = "disconnected"
				m.qrCode = ""
				m.qrPNG = nil
				m.qrASCII = ""
				m.lastError = "QR code expired — call wa_pair again to generate a fresh QR"
				m.updatedAt = time.Now().Unix()
			default:
				m.lastError = "pairing event: " + item.Event
				m.updatedAt = time.Now().Unix()
			}
			m.mu.Unlock()
		}
	}()

	return nil
}

// RestartPairing restarts the QR pairing channel if unpaired.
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
	m.pairingCode = ""
	m.lastError = ""
	return m.startQRFlowLocked()
}

// PairWithPhone requests an 8-digit WhatsApp linked-device pairing code for the given phone number.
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
		if err := m.startQRFlowLocked(); err != nil {
			m.mu.Unlock()
			return "", err
		}
	}
	client := m.client
	m.mu.Unlock()

	// Wait briefly for the websocket handshake/first QR frame before requesting the phone pairing code.
	time.Sleep(1500 * time.Millisecond)

	code, err := client.PairPhone(ctx, digits, true, whatsmeow.PairClientChrome, "Chrome (macOS)")
	if err != nil {
		m.mu.Lock()
		m.lastError = err.Error()
		m.updatedAt = time.Now().Unix()
		m.mu.Unlock()
		return "", fmt.Errorf("request pairing code: %w", err)
	}

	m.mu.Lock()
	m.state = "pairing"
	m.pairingCode = code
	m.lastError = ""
	m.updatedAt = time.Now().Unix()
	m.mu.Unlock()
	return code, nil
}

// ResetSession atomically disconnects, wipes the whatsmeow Signal/app-state session DB,
// and re-initializes cleanly for a fresh pairing (preventing app-state key corruption).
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
	m.container = nil

	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(m.sessionDBPath + suffix)
	}

	m.qrCode = ""
	m.qrPNG = nil
	m.qrASCII = ""
	m.pairingCode = ""
	m.lastError = ""
	m.state = "disconnected"
	m.updatedAt = time.Now().Unix()

	return m.initAndConnectLocked(ctx, restartQR)
}

func (m *Manager) Status() StatusSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var qrPNGCopy []byte
	if len(m.qrPNG) > 0 {
		qrPNGCopy = make([]byte, len(m.qrPNG))
		copy(qrPNGCopy, m.qrPNG)
	}

	snap := StatusSnapshot{
		State:       m.state,
		QRCode:      m.qrCode,
		QRPNG:       qrPNGCopy,
		QRASCII:     m.qrASCII,
		PairingCode: m.pairingCode,
		LastError:   m.lastError,
		UpdatedAt:   m.updatedAt,
	}
	if m.client != nil {
		snap.Connected = m.client.IsConnected()
		if m.client.Store != nil && m.client.Store.ID != nil {
			snap.Paired = true
			snap.JID = m.client.Store.ID.ToNonAD().String()
			snap.Phone = m.client.Store.ID.User
			snap.PushName = m.client.Store.PushName
			if snap.Connected {
				snap.State = "connected"
				snap.QRCode = ""
				snap.QRPNG = nil
				snap.QRASCII = ""
			}
		}
	}
	return snap
}

// WaitForQR polls until a QR frame arrives, WhatsApp pairs, an error occurs, or timeout expires.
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

func cleanDigits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func normalizeJID(ctx context.Context, client *whatsmeow.Client, st *store.Store, jid types.JID) string {
	if jid.IsEmpty() {
		return ""
	}
	clean := jid.ToNonAD()
	if clean.Server == types.HiddenUserServer {
		if client != nil && client.Store != nil && client.Store.LIDs != nil {
			if pn, err := client.Store.LIDs.GetPNForLID(ctx, clean); err == nil && !pn.IsEmpty() {
				pnClean := pn.ToNonAD().String()
				_ = st.UpsertLIDMapping(ctx, clean.String(), pnClean)
				return pnClean
			}
		}
		return st.ResolveLID(ctx, clean.String())
	}
	return clean.String()
}
