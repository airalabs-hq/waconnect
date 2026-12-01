package mcp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/airalabs-hq/waconnect/internal/db"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

const Version = "0.3.0"

// Tokens holds the two static Bearer tokens (full access vs read-only).
type Tokens struct {
	Full     string `json:"full"`
	ReadOnly string `json:"read_only"`
}

// Service owns two pre-built, cached MCP server singletons (full & read-only)
// exposing 6 zero-hop composite tools + 2 MCP resources with zero per-request reflection.
type Service struct {
	db      *db.DB
	ctrl    wa.Controller
	tokens  Tokens
	fullSrv *sdkmcp.Server
	roSrv   *sdkmcp.Server

	mu       sync.Mutex
	sends    []time.Time
	lastSend time.Time
}

func New(database *db.DB, ctrl wa.Controller, tokens Tokens) *Service {
	s := &Service{db: database, ctrl: ctrl, tokens: tokens}
	s.fullSrv = s.buildServer(true)
	s.roSrv = s.buildServer(false)
	return s
}

func boolPtr(v bool) *bool { return &v }

// Handler returns the hardened HTTP handler exposing ONLY `/mcp` and `/healthz`.
func (s *Service) Handler() http.Handler {
	streamHandler := sdkmcp.NewStreamableHTTPHandler(func(r *http.Request) *sdkmcp.Server {
		if r.Header.Get("X-WAC-Scope") == "ro" {
			return s.roSrv
		}
		return s.fullSrv
	}, &sdkmcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
	})
	protected := http.NewCrossOriginProtection().Handler(streamHandler)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		snap := s.ctrl.Status()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "service": "waconnect", "version": Version,
			"state": snap.State, "paired": snap.Paired, "connected": snap.Connected,
		})
	})
	mux.Handle("/mcp", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := extractBearer(r)
		if tok == "" {
			writeHTTPErr(w, http.StatusUnauthorized, "missing Authorization: Bearer <token>")
			return
		}
		switch {
		case subtle.ConstantTimeCompare([]byte(tok), []byte(s.tokens.Full)) == 1:
			r.Header.Del("X-WAC-Scope")
		case subtle.ConstantTimeCompare([]byte(tok), []byte(s.tokens.ReadOnly)) == 1:
			r.Header.Set("X-WAC-Scope", "ro")
		default:
			writeHTTPErr(w, http.StatusUnauthorized, "invalid token")
			return
		}
		protected.ServeHTTP(w, r)
	}))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := strings.ToLower(strings.TrimSpace(r.Host)); h != "" && !isLoopbackHost(h) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Service) buildServer(full bool) *sdkmcp.Server {
	mode := "read_only"
	if full {
		mode = "read_send"
	}
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "waconnect", Version: Version}, &sdkmcp.ServerOptions{
		Instructions: "Zero-hop pure-MCP WhatsApp hub. All tools accept natural names, phone numbers, JIDs, or @lids directly (no separate resolve step needed). Start with wa_brief for connection status + daily inbox catch-up; use wa_chat to browse or read any person/group in 1 call; use wa_search with relative dates (e.g. '7d', 'today') and context_messages; use wa_download to fetch an image, PDF, document, or voice note locally on demand; call wa_pair if unpaired; always confirm recipient + exact wording in chat before calling wa_send.",
	})

	// 4 Read-only composite tools
	s.regBrief(srv, mode)
	s.regChat(srv)
	s.regSearch(srv)
	s.regDownload(srv)

	if full {
		// +3 Action/Admin tools = 7 total
		s.regSend(srv)
		s.regPair(srv)
		s.regFirewall(srv)
	}

	s.regResources(srv, mode)
	return srv
}

// --- Native MCP Resources ---

func (s *Service) regResources(srv *sdkmcp.Server, mode string) {
	srv.AddResource(&sdkmcp.Resource{
		URI:         "whatsapp://status",
		Name:        "WhatsApp Connection Status",
		Description: "Live WhatsApp link status, sync counts, and active MCP mode",
		MIMEType:    "application/json",
	}, func(ctx context.Context, req *sdkmcp.ReadResourceRequest) (*sdkmcp.ReadResourceResult, error) {
		snap := s.ctrl.Status()
		b, _ := json.MarshalIndent(map[string]any{
			"state": snap.State, "paired": snap.Paired, "connected": snap.Connected,
			"phone": snap.Phone, "push_name": snap.PushName, "mode": mode, "stats": s.db.Stats(ctx),
		}, "", "  ")
		return &sdkmcp.ReadResourceResult{
			Contents: []*sdkmcp.ResourceContents{{URI: req.Params.URI, MIMEType: "application/json", Text: string(b)}},
		}, nil
	})

	srv.AddResource(&sdkmcp.Resource{
		URI:         "whatsapp://brief",
		Name:        "24h WhatsApp Inbox Brief",
		Description: "Live 24-hour snapshot of unreplied direct chats, active groups, and recent media",
		MIMEType:    "application/json",
	}, func(ctx context.Context, req *sdkmcp.ReadResourceRequest) (*sdkmcp.ReadResourceResult, error) {
		brief, err := s.db.Brief(ctx, 24, false, 3, 15)
		if err != nil {
			return nil, err
		}
		b, _ := json.MarshalIndent(brief, "", "  ")
		return &sdkmcp.ReadResourceResult{
			Contents: []*sdkmcp.ResourceContents{{URI: req.Params.URI, MIMEType: "application/json", Text: string(b)}},
		}, nil
	})
}

// --- Tool 1: wa_brief (1-call status + daily catch-up) ---

type briefArgs struct {
	Hours           int  `json:"hours,omitempty" jsonschema:"Lookback window in hours for active groups and media (default 24, max 168)"`
	OnlyDirect      bool `json:"only_direct,omitempty" jsonschema:"If true, omit group activity and return only 1-on-1 unreplied chats"`
	MessagesPerChat *int `json:"messages_per_chat,omitempty" jsonschema:"Recent messages embedded inline per chat (default 3, max 10, 0 for counts only)"`
	Limit           int  `json:"limit,omitempty" jsonschema:"Max unreplied chats and groups to include (default 15, max 50)"`
}

type briefOut struct {
	State           string             `json:"state"`
	Paired          bool               `json:"paired"`
	Connected       bool               `json:"connected"`
	Phone           string             `json:"phone,omitempty"`
	PushName        string             `json:"push_name,omitempty"`
	Mode            string             `json:"mode"`
	Stats           db.Stats           `json:"stats"`
	UnrepliedDirect []db.BriefChatItem `json:"unreplied_direct"`
	ActiveGroups    []db.BriefChatItem `json:"active_groups,omitempty"`
	RecentMedia     []db.Message       `json:"recent_media,omitempty"`
	NextStep        string             `json:"next_step,omitempty"`
}

func (s *Service) regBrief(srv *sdkmcp.Server, mode string) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_brief",
		Description: "1-call WhatsApp status + inbox brief: returns connection state, sync counts, unreplied direct chats (with recent messages inline), active groups, and recent media.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args briefArgs) (*sdkmcp.CallToolResult, briefOut, error) {
		snap := s.ctrl.Status()
		msgsPer := 3
		if args.MessagesPerChat != nil {
			msgsPer = *args.MessagesPerChat
		}
		data, err := s.db.Brief(ctx, args.Hours, args.OnlyDirect, msgsPer, args.Limit)
		if err != nil {
			return nil, briefOut{}, err
		}
		out := briefOut{
			State: snap.State, Paired: snap.Paired, Connected: snap.Connected,
			Phone: snap.Phone, PushName: snap.PushName, Mode: mode,
			Stats: data.Stats, UnrepliedDirect: data.UnrepliedDirect,
			ActiveGroups: data.ActiveGroups, RecentMedia: data.RecentMedia,
		}
		if !snap.Paired {
			out.NextStep = "WhatsApp is not linked yet. Call wa_pair to show a scannable QR code in chat (or pass phone='<countrycode+number>' for an 8-digit pairing code)."
		}
		return nil, out, nil
	})
}

// --- Tool 2: wa_chat (1-call universal chat reader, digest, resolver & browser) ---

type chatArgs struct {
	Chat       string `json:"chat,omitempty" jsonschema:"Contact name, phone number, JID, or @lid (auto-resolved; omit to browse recent chats)"`
	Query      string `json:"query,omitempty" jsonschema:"Optional name/phone filter when browsing chats (chat omitted)"`
	OnlyGroups bool   `json:"only_groups,omitempty" jsonschema:"When browsing chats, return only groups"`
	OnlyDirect bool   `json:"only_direct,omitempty" jsonschema:"When browsing chats, return only 1-on-1 direct chats"`
	Hours      int    `json:"hours,omitempty" jsonschema:"Optional digest lookback window in hours (e.g. 24)"`
	After      string `json:"after,omitempty" jsonschema:"Start time filter (e.g. '24h', '7d', 'today', 'yesterday', '2026-11-30', or RFC3339)"`
	Before     string `json:"before,omitempty" jsonschema:"End time cursor/filter (same formats as after)"`
	Limit      int    `json:"limit,omitempty" jsonschema:"Max messages or chats to return (default 30, max 150)"`
}

type formattedMsg struct {
	ID         string `json:"id"`
	Time       string `json:"time"`
	Timestamp  int64  `json:"timestamp"`
	Sender     string `json:"sender"`
	FromMe     bool   `json:"from_me"`
	Type       string `json:"type"`
	Text       string `json:"text,omitempty"`
	Caption    string `json:"caption,omitempty"`
	Filename   string `json:"filename,omitempty"`
	Transcript string `json:"transcript,omitempty"`
	ReplyToID  string `json:"reply_to_id,omitempty"`
	ChatJID    string `json:"chat_jid,omitempty"`
	ChatName   string `json:"chat_name,omitempty"`
}

type chatOut struct {
	Ambiguous    bool            `json:"ambiguous,omitempty"`
	Candidates   []db.Chat       `json:"candidates,omitempty"`
	Chat         *db.Chat        `json:"chat,omitempty"`
	Summary      *db.ChatSummary `json:"summary,omitempty"`
	Participants []string        `json:"participants,omitempty"`
	Messages     []formattedMsg  `json:"messages,omitempty"`
	Chats        []db.Chat       `json:"chats,omitempty"`
	Contacts     []db.Contact    `json:"contacts,omitempty"`
	Count        int             `json:"count"`
}

func (s *Service) regChat(srv *sdkmcp.Server) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_chat",
		Description: "1-call universal chat tool: pass a person/group name, phone, or JID in `chat` to auto-resolve and read chronological messages (with optional `hours`/`after` digest window), or omit `chat` to list/search chats and contacts.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args chatArgs) (*sdkmcp.CallToolResult, chatOut, error) {
		target := strings.TrimSpace(args.Chat)
		if target == "" {
			chats, err := s.db.ListChats(ctx, db.ListFilter{
				Query: args.Query, OnlyGroups: args.OnlyGroups, OnlyDirect: args.OnlyDirect, Limit: clamp(args.Limit, 25, 100),
			})
			if err != nil {
				return nil, chatOut{}, err
			}
			for i := range chats {
				chats[i].LastMessageText = db.RedactOTP(chats[i].LastMessageText)
			}
			var contacts []db.Contact
			if strings.TrimSpace(args.Query) != "" {
				contacts, _ = s.db.ResolveContact(ctx, args.Query, 10)
			}
			return nil, chatOut{Chats: chats, Contacts: contacts, Count: len(chats)}, nil
		}

		if s.db.IsBlocked(target) {
			return nil, chatOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", target)
		}
		exact, candidates := s.db.ResolveChat(target)
		if exact == nil && len(candidates) > 0 {
			for i := range candidates {
				candidates[i].LastMessageText = db.RedactOTP(candidates[i].LastMessageText)
			}
			return nil, chatOut{Ambiguous: true, Candidates: candidates, Count: len(candidates)}, nil
		}
		if exact == nil {
			return nil, chatOut{}, fmt.Errorf("no chat or contact found matching %q", target)
		}
		if s.db.IsBlocked(exact.JID) {
			return nil, chatOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", exact.JID)
		}

		now := time.Now()
		var afterTS, beforeTS int64
		if args.Hours > 0 {
			afterTS = now.Add(-time.Duration(clamp(args.Hours, 1, 720)) * time.Hour).Unix()
		}
		if strings.TrimSpace(args.After) != "" {
			ts, err := db.ParseTimeSpec(args.After, now)
			if err != nil {
				return nil, chatOut{}, err
			}
			afterTS = ts
		}
		if strings.TrimSpace(args.Before) != "" {
			ts, err := db.ParseTimeSpec(args.Before, now)
			if err != nil {
				return nil, chatOut{}, err
			}
			beforeTS = ts
		}

		msgs, err := s.db.ReadThread(ctx, exact.JID, clamp(args.Limit, 30, 150), afterTS, beforeTS)
		if err != nil {
			return nil, chatOut{}, err
		}
		seen := map[string]bool{}
		var parts []string
		for _, m := range msgs {
			name := m.SenderName
			if name == "" {
				name = m.SenderJID
			}
			if name != "" && !seen[name] {
				seen[name] = true
				parts = append(parts, name)
			}
		}
		exact.LastMessageText = db.RedactOTP(exact.LastMessageText)
		sum := s.db.ChatSummary(ctx, exact.JID)
		return nil, chatOut{
			Chat: exact, Summary: &sum, Participants: parts,
			Messages: fmtMsgs(msgs, false), Count: len(msgs),
		}, nil
	})
}

// --- Tool 3: wa_search (1-call FTS5 + media/date/sender filters + inline surrounding context) ---

type searchArgs struct {
	Query           string `json:"query,omitempty" jsonschema:"Full-text search keywords (optional if filtering by chat/sender/msg_type/date)"`
	Chat            string `json:"chat,omitempty" jsonschema:"Optional chat name, phone, JID, or @lid to scope search"`
	Sender          string `json:"sender,omitempty" jsonschema:"Optional sender name or JID substring filter"`
	MsgType         string `json:"msg_type,omitempty" jsonschema:"Optional filter: text, voice_note, audio, document, image, video, link, poll, location"`
	After           string `json:"after,omitempty" jsonschema:"Start time filter (e.g. '7d', '24h', 'today', 'yesterday', '2026-11-30')"`
	Before          string `json:"before,omitempty" jsonschema:"End time filter"`
	ContextMessages int    `json:"context_messages,omitempty" jsonschema:"Messages before/after each hit to include inline (default 1, max 5)"`
	Limit           int    `json:"limit,omitempty" jsonschema:"Max hits (default 15, max 60)"`
}

type formattedHit struct {
	Message       formattedMsg   `json:"message"`
	ContextBefore []formattedMsg `json:"context_before,omitempty"`
	ContextAfter  []formattedMsg `json:"context_after,omitempty"`
}

type searchOut struct {
	Ambiguous  bool           `json:"ambiguous,omitempty"`
	Candidates []db.Chat      `json:"candidates,omitempty"`
	Query      string         `json:"query,omitempty"`
	Count      int            `json:"count"`
	Hits       []formattedHit `json:"hits"`
}

func (s *Service) regSearch(srv *sdkmcp.Server) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_search",
		Description: "1-call FTS5 search with filters (chat name/JID, sender, msg_type like voice_note/document/link, relative dates like '7d') and inline surrounding context messages.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args searchArgs) (*sdkmcp.CallToolResult, searchOut, error) {
		var chatJID string
		if c := strings.TrimSpace(args.Chat); c != "" {
			if s.db.IsBlocked(c) {
				return nil, searchOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", c)
			}
			exact, candidates := s.db.ResolveChat(c)
			if exact == nil && len(candidates) > 0 {
				return nil, searchOut{Ambiguous: true, Candidates: candidates, Count: len(candidates)}, nil
			}
			if exact == nil {
				return nil, searchOut{}, fmt.Errorf("no chat found matching %q", c)
			}
			chatJID = exact.JID
		}

		now := time.Now()
		afterTS, err := db.ParseTimeSpec(args.After, now)
		if err != nil {
			return nil, searchOut{}, err
		}
		beforeTS, err := db.ParseTimeSpec(args.Before, now)
		if err != nil {
			return nil, searchOut{}, err
		}

		ctxN := args.ContextMessages
		if ctxN == 0 && strings.TrimSpace(args.Query) != "" {
			ctxN = 1
		}
		rawHits, err := s.db.SearchMessages(ctx, db.SearchOptions{
			Query: args.Query, ChatJID: chatJID, Sender: args.Sender, MsgType: args.MsgType,
			AfterTS: afterTS, BeforeTS: beforeTS, ContextMessages: ctxN, Limit: args.Limit,
		})
		if err != nil {
			return nil, searchOut{}, err
		}

		hits := make([]formattedHit, 0, len(rawHits))
		for _, h := range rawHits {
			fh := formattedHit{Message: fmtOneMsg(h.Message, true)}
			if len(h.ContextBefore) > 0 {
				fh.ContextBefore = fmtMsgs(h.ContextBefore, false)
			}
			if len(h.ContextAfter) > 0 {
				fh.ContextAfter = fmtMsgs(h.ContextAfter, false)
			}
			hits = append(hits, fh)
		}
		return nil, searchOut{Query: args.Query, Count: len(hits), Hits: hits}, nil
	})
}

// --- Tool 4: wa_download (on-demand local media download for image/PDF/document/voice_note) ---

type downloadArgs struct {
	Chat      string `json:"chat" jsonschema:"Chat name, phone number, JID, or @lid containing the message"`
	MessageID string `json:"message_id" jsonschema:"Message ID of the image, document, PDF, video, or voice note to download"`
}

type downloadOut struct {
	Ambiguous  bool      `json:"ambiguous,omitempty"`
	Candidates []db.Chat `json:"candidates,omitempty"`
	ChatJID    string    `json:"chat_jid,omitempty"`
	ChatName   string    `json:"chat_name,omitempty"`
	MessageID  string    `json:"message_id,omitempty"`
	FilePath   string    `json:"file_path,omitempty"`
	MimeType   string    `json:"mime_type,omitempty"`
	Filename   string    `json:"filename,omitempty"`
	MsgType    string    `json:"msg_type,omitempty"`
	Caption    string    `json:"caption,omitempty"`
	Bytes      int       `json:"bytes,omitempty"`
	Cached     bool      `json:"cached,omitempty"`
}

func (s *Service) regDownload(srv *sdkmcp.Server) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_download",
		Description: "Download a WhatsApp image, PDF/document, video, or voice note to local disk on demand (cached under ~/.waconnect/media/) and return its local file_path.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args downloadArgs) (*sdkmcp.CallToolResult, downloadOut, error) {
		target := strings.TrimSpace(args.Chat)
		msgID := strings.TrimSpace(args.MessageID)
		if target == "" || msgID == "" {
			return nil, downloadOut{}, fmt.Errorf("chat and message_id are required")
		}
		if s.db.IsBlocked(target) {
			return nil, downloadOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", target)
		}
		exact, candidates := s.db.ResolveChat(target)
		if exact == nil && len(candidates) > 0 {
			return nil, downloadOut{Ambiguous: true, Candidates: candidates}, nil
		}
		if exact == nil {
			return nil, downloadOut{}, fmt.Errorf("no chat found matching %q", target)
		}
		if s.db.IsBlocked(exact.JID) {
			return nil, downloadOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", exact.JID)
		}
		res, err := s.ctrl.DownloadMedia(ctx, exact.JID, msgID)
		if err != nil {
			return nil, downloadOut{}, err
		}
		return nil, downloadOut{
			ChatJID: exact.JID, ChatName: exact.Name, MessageID: msgID,
			FilePath: res.FilePath, MimeType: res.MimeType, Filename: res.Filename,
			MsgType: res.MsgType, Caption: db.RedactOTP(res.Caption), Bytes: res.Bytes, Cached: res.Cached,
		}, nil
	})
}

// --- Tool 5: wa_send (1-call unambiguous send or emoji reaction) ---

type sendArgs struct {
	Chat       string `json:"chat" jsonschema:"Recipient name, phone number, JID, or @lid (refuses and lists candidates if ambiguous)"`
	Body       string `json:"body,omitempty" jsonschema:"Text message to send (required unless react_emoji is set)"`
	ReplyToID  string `json:"reply_to_id,omitempty" jsonschema:"Message ID to quote-reply to (or react to when react_emoji is set)"`
	ReactEmoji string `json:"react_emoji,omitempty" jsonschema:"Optional emoji reaction (e.g. 👍, ❤️) to apply to reply_to_id"`
}

type sendOut struct {
	Status     string    `json:"status"`
	MessageID  string    `json:"message_id,omitempty"`
	ChatJID    string    `json:"chat_jid,omitempty"`
	ChatName   string    `json:"chat_name,omitempty"`
	Ambiguous  bool      `json:"ambiguous,omitempty"`
	Candidates []db.Chat `json:"candidates,omitempty"`
}

func (s *Service) regSend(srv *sdkmcp.Server) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_send",
		Description: "Send a WhatsApp message or emoji reaction (accepts name, phone, or JID; refuses if ambiguous). Always confirm recipient and exact wording with the user in chat before calling.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: boolPtr(true), OpenWorldHint: boolPtr(true)},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args sendArgs) (*sdkmcp.CallToolResult, sendOut, error) {
		target := strings.TrimSpace(args.Chat)
		if target == "" {
			return nil, sendOut{}, fmt.Errorf("chat is required")
		}
		if s.db.IsBlocked(target) {
			return nil, sendOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", target)
		}
		exact, candidates := s.db.ResolveChat(target)
		if exact == nil && len(candidates) > 0 {
			return nil, sendOut{Status: "ambiguous", Ambiguous: true, Candidates: candidates}, nil
		}
		if exact == nil {
			return nil, sendOut{}, fmt.Errorf("no recipient found matching %q (pass full phone with country code or JID)", target)
		}
		if s.db.IsBlocked(exact.JID) {
			return nil, sendOut{}, fmt.Errorf("chat %q is blocked by privacy firewall", exact.JID)
		}
		if err := s.canSend(); err != nil {
			return nil, sendOut{}, err
		}

		if emoji := strings.TrimSpace(args.ReactEmoji); emoji != "" {
			msgID, err := s.ctrl.SendReaction(ctx, exact.JID, args.ReplyToID, emoji)
			if err != nil {
				return nil, sendOut{}, err
			}
			s.recordSend()
			return nil, sendOut{Status: "reacted", MessageID: msgID, ChatJID: exact.JID, ChatName: exact.Name}, nil
		}

		msgID, err := s.ctrl.SendText(ctx, exact.JID, args.Body, args.ReplyToID)
		if err != nil {
			return nil, sendOut{}, err
		}
		s.recordSend()
		return nil, sendOut{Status: "sent", MessageID: msgID, ChatJID: exact.JID, ChatName: exact.Name}, nil
	})
}

// --- Tool 5: wa_pair (inline PNG + compact Unicode QR or 8-digit phone code) ---

type pairArgs struct {
	Phone string `json:"phone,omitempty" jsonschema:"Optional international phone number with country code (digits only, e.g. 919876543210) for an 8-digit pairing code"`
	Reset bool   `json:"reset,omitempty" jsonschema:"If true, unlink any existing session and start a fresh pairing flow"`
}

func (s *Service) regPair(srv *sdkmcp.Server) {
	sdkmcp.AddTool[pairArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_pair",
		Description: "Link WhatsApp directly in chat. Returns an inline PNG QR image + compact text QR, or an 8-digit pairing code when phone is provided.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: boolPtr(false), OpenWorldHint: boolPtr(false)},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args pairArgs) (*sdkmcp.CallToolResult, any, error) {
		phone := strings.TrimSpace(args.Phone)
		if args.Reset {
			if err := s.ctrl.ResetSession(ctx, phone == ""); err != nil {
				return nil, nil, err
			}
		}
		snap := s.ctrl.Status()
		if snap.Paired && !args.Reset {
			return &sdkmcp.CallToolResult{
				Content: []sdkmcp.Content{&sdkmcp.TextContent{
					Text: fmt.Sprintf("WhatsApp is already paired (%s, JID: %s). Pass reset=true to relink.", snap.Phone, snap.JID),
				}},
			}, nil, nil
		}
		if phone != "" {
			code, err := s.ctrl.PairWithPhone(ctx, phone)
			if err != nil {
				return nil, nil, err
			}
			return &sdkmcp.CallToolResult{
				Content: []sdkmcp.Content{&sdkmcp.TextContent{
					Text: fmt.Sprintf("WhatsApp 8-digit pairing code: **%s**\n\nOn your phone: **WhatsApp → Settings → Linked Devices → Link a Device → Link with phone number instead** and enter `%s`.", code, code),
				}},
			}, nil, nil
		}
		if len(snap.QRPNG) == 0 && snap.QRASCII == "" {
			_ = s.ctrl.RestartPairing(ctx)
			snap = s.ctrl.WaitForQR(ctx, 8*time.Second)
		}
		if snap.Paired {
			return &sdkmcp.CallToolResult{
				Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: fmt.Sprintf("WhatsApp paired (%s).", snap.Phone)}},
			}, nil, nil
		}
		if len(snap.QRPNG) == 0 && snap.QRASCII == "" {
			msg := snap.LastError
			if msg == "" {
				msg = "timed out waiting for QR code; retry wa_pair or pass phone='<countrycode+number>'"
			}
			return nil, nil, fmt.Errorf("%s", msg)
		}
		var content []sdkmcp.Content
		if len(snap.QRPNG) > 0 {
			content = append(content, &sdkmcp.ImageContent{Data: snap.QRPNG, MIMEType: "image/png"})
		}
		var txt strings.Builder
		txt.WriteString("Open **WhatsApp → Settings → Linked Devices → Link a Device** and scan the QR code above.\n\n")
		if snap.QRASCII != "" {
			txt.WriteString("Fallback text QR:\n```text\n" + snap.QRASCII)
			if !strings.HasSuffix(snap.QRASCII, "\n") {
				txt.WriteString("\n")
			}
			txt.WriteString("```\n\n")
		}
		txt.WriteString("Or call `wa_pair(phone=\"<countrycode+number>\")` for an 8-digit code. Call `wa_brief` once scanned.")
		content = append(content, &sdkmcp.TextContent{Text: txt.String()})
		return &sdkmcp.CallToolResult{Content: content}, nil, nil
	})
}

// --- Tool 6: wa_firewall (block/unblock by name, phone, or JID) ---

type firewallArgs struct {
	Action string `json:"action" jsonschema:"Action: list, block, or unblock"`
	Chat   string `json:"chat,omitempty" jsonschema:"Chat name, phone number, JID, or @lid to block or unblock"`
}

type firewallOut struct {
	Action       string    `json:"action"`
	ChatJID      string    `json:"chat_jid,omitempty"`
	Ambiguous    bool      `json:"ambiguous,omitempty"`
	Candidates   []db.Chat `json:"candidates,omitempty"`
	BlockedChats []db.Chat `json:"blocked_chats"`
}

func (s *Service) regFirewall(srv *sdkmcp.Server) {
	sdkmcp.AddTool(srv, &sdkmcp.Tool{
		Name:        "wa_firewall",
		Description: "Manage the privacy firewall in chat: list, block, or unblock a chat by name, phone, or JID.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: boolPtr(false), OpenWorldHint: boolPtr(false)},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args firewallArgs) (*sdkmcp.CallToolResult, firewallOut, error) {
		action := strings.ToLower(strings.TrimSpace(args.Action))
		if action == "" {
			action = "list"
		}
		var resolvedJID string
		switch action {
		case "list":
		case "block", "unblock":
			c := strings.TrimSpace(args.Chat)
			if c == "" {
				return nil, firewallOut{}, fmt.Errorf("chat is required for %q", action)
			}
			if action == "unblock" && strings.Contains(c, "@") {
				resolvedJID = s.db.ResolveLID(c)
			} else if action == "unblock" {
				// Check blocked list directly by name/phone/JID.
				blockedList, _ := s.db.BlockedChats(ctx)
				cLow := strings.ToLower(c)
				for _, b := range blockedList {
					if strings.EqualFold(b.JID, c) || strings.EqualFold(b.Name, c) || strings.Contains(strings.ToLower(b.Name), cLow) || (b.Phone != "" && strings.Contains(b.Phone, c)) {
						resolvedJID = b.JID
						break
					}
				}
				if resolvedJID == "" {
					return nil, firewallOut{}, fmt.Errorf("no blocked chat found matching %q", c)
				}
			} else {
				exact, candidates := s.db.ResolveChat(c)
				if exact == nil && len(candidates) > 0 {
					blocked, _ := s.db.BlockedChats(ctx)
					return nil, firewallOut{Action: action, Ambiguous: true, Candidates: candidates, BlockedChats: blocked}, nil
				}
				if exact == nil {
					return nil, firewallOut{}, fmt.Errorf("no chat found matching %q", c)
				}
				resolvedJID = exact.JID
			}
			if err := s.db.SetChatBlocked(ctx, resolvedJID, action == "block"); err != nil {
				return nil, firewallOut{}, err
			}
		default:
			return nil, firewallOut{}, fmt.Errorf("unknown action %q (expected list, block, or unblock)", action)
		}
		blocked, err := s.db.BlockedChats(ctx)
		if err != nil {
			return nil, firewallOut{}, err
		}
		return nil, firewallOut{Action: action, ChatJID: resolvedJID, BlockedChats: blocked}, nil
	})
}

func (s *Service) canSend() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if !s.lastSend.IsZero() && now.Sub(s.lastSend) < 2*time.Second {
		return fmt.Errorf("rate limited: wait 2 seconds between sends")
	}
	cutoff := now.Add(-1 * time.Hour)
	kept := s.sends[:0]
	for _, ts := range s.sends {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	s.sends = kept
	if len(kept) >= 15 {
		return fmt.Errorf("hourly send cap reached (15/hr)")
	}
	return nil
}

func (s *Service) recordSend() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.sends = append(s.sends, now)
	s.lastSend = now
}

// --- Client & Self-Healing Stdio Proxy Helpers ---

type bearerRT struct {
	base  http.RoundTripper
	token string
}

func (b *bearerRT) RoundTrip(r *http.Request) (*http.Response, error) {
	r2 := r.Clone(r.Context())
	r2.Header.Set("Authorization", "Bearer "+b.token)
	return b.base.RoundTrip(r2)
}

func connectClient(ctx context.Context, mcpURL, token string) (*sdkmcp.ClientSession, error) {
	cli := sdkmcp.NewClient(&sdkmcp.Implementation{Name: "waconnect-cli", Version: Version}, nil)
	return cli.Connect(ctx, &sdkmcp.StreamableClientTransport{
		Endpoint:             mcpURL,
		HTTPClient:           &http.Client{Timeout: 15 * time.Second, Transport: &bearerRT{base: http.DefaultTransport, token: token}},
		DisableStandaloneSSE: true,
	}, nil)
}

func ListTools(ctx context.Context, mcpURL, token string) ([]string, error) {
	cCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	sess, err := connectClient(cCtx, mcpURL, token)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sess.Close() }()
	res, err := sess.ListTools(cCtx, nil)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(res.Tools))
	for _, t := range res.Tools {
		names = append(names, t.Name)
	}
	return names, nil
}

func CallTool(ctx context.Context, mcpURL, token, name string, args map[string]any) (*sdkmcp.CallToolResult, error) {
	cCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	sess, err := connectClient(cCtx, mcpURL, token)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sess.Close() }()
	return sess.CallTool(cCtx, &sdkmcp.CallToolParams{Name: name, Arguments: args})
}

func RunStdioProxy(ctx context.Context, resolveEndpoint func() string, ensureDaemon func() (string, error), token string, in io.Reader, out io.Writer) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("token is required")
	}
	client := &http.Client{Timeout: 60 * time.Second}
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		ep := resolveEndpoint()
		resp, body, err := postRPC(ctx, client, ep, token, line)
		if err != nil && ensureDaemon != nil {
			if newEp, startErr := ensureDaemon(); startErr == nil && newEp != "" {
				ep = newEp
				resp, body, err = postRPC(ctx, client, ep, token, line)
			}
		}
		if err != nil {
			writeRPCError(out, line, -32000, fmt.Sprintf("waconnect daemon unreachable at %s: %v", ep, err))
			continue
		}
		if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent || len(bytes.TrimSpace(body)) == 0 {
			continue
		}
		if resp.StatusCode >= 400 {
			writeRPCError(out, line, -32001, fmt.Sprintf("daemon HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body))))
			continue
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, body); err == nil {
			_, _ = fmt.Fprintln(out, compact.String())
		} else {
			_, _ = fmt.Fprintln(out, strings.TrimSpace(string(body)))
		}
	}
	return scanner.Err()
}

func postRPC(ctx context.Context, client *http.Client, endpoint, token string, line []byte) (*http.Response, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(line))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp, body, readErr
}

func writeRPCError(out io.Writer, reqLine []byte, code int, msg string) {
	var env struct {
		ID any `json:"id"`
	}
	_ = json.Unmarshal(reqLine, &env)
	if env.ID == nil {
		return
	}
	if b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": env.ID, "error": map[string]any{"code": code, "message": msg},
	}); err == nil {
		_, _ = fmt.Fprintln(out, string(b))
	}
}

func fmtOneMsg(m db.Message, includeChat bool) formattedMsg {
	sender := m.SenderName
	if m.FromMe {
		sender = "Me"
	} else if sender == "" {
		sender = m.SenderJID
	}
	fm := formattedMsg{
		ID: m.ID, Time: time.Unix(m.Timestamp, 0).Format(time.RFC3339), Timestamp: m.Timestamp,
		Sender: sender, FromMe: m.FromMe, Type: m.MsgType,
		Text: db.RedactOTP(m.Body), Caption: db.RedactOTP(m.MediaCaption),
		Filename: m.MediaFilename, Transcript: db.RedactOTP(m.Transcript), ReplyToID: m.ReplyToID,
	}
	if includeChat {
		fm.ChatJID, fm.ChatName = m.ChatJID, m.ChatName
	}
	return fm
}

func fmtMsgs(msgs []db.Message, includeChat bool) []formattedMsg {
	out := make([]formattedMsg, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, fmtOneMsg(m, includeChat))
	}
	return out
}

func extractBearer(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func writeHTTPErr(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": msg})
}

func isLoopbackHost(host string) bool {
	if strings.HasPrefix(host, "[::1]") {
		return true
	}
	if idx := strings.LastIndex(host, ":"); idx != -1 {
		host = host[:idx]
	}
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}

func clamp(val, def, max int) int {
	if val <= 0 {
		return def
	}
	if val > max {
		return max
	}
	return val
}
