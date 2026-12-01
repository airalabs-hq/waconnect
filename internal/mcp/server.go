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

const Version = "0.4.0"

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
		Instructions: "Pure-MCP WhatsApp hub. Tools accept names, phones, JIDs, or @lids directly. Use wa_brief for status + inbox catch-up; wa_chat to read/browse chats; wa_search for FTS5 history search; wa_pair if unpaired; confirm recipient & exact text before wa_send.",
	})

	// 3 Read-only composite tools
	s.regBrief(srv, mode)
	s.regChat(srv)
	s.regSearch(srv)

	if full {
		// +3 Action/Admin tools = 6 total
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
		b, _ := json.Marshal(map[string]any{
			"state": snap.State, "paired": snap.Paired, "connected": snap.Connected,
			"phone": snap.Phone, "push_name": snap.PushName, "mode": mode, "stats": s.db.Stats(ctx),
		})
		return &sdkmcp.ReadResourceResult{
			Contents: []*sdkmcp.ResourceContents{{URI: req.Params.URI, MIMEType: "application/json", Text: string(b)}},
		}, nil
	})

	srv.AddResource(&sdkmcp.Resource{
		URI:         "whatsapp://brief",
		Name:        "24h WhatsApp Inbox Brief",
		Description: "Compact 24h inbox snapshot (unreplied DMs, active groups, recent media)",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *sdkmcp.ReadResourceRequest) (*sdkmcp.ReadResourceResult, error) {
		txt, err := s.buildBriefText(ctx, mode, 24, false, 1, 8)
		if err != nil {
			return nil, err
		}
		return &sdkmcp.ReadResourceResult{
			Contents: []*sdkmcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/markdown", Text: txt}},
		}, nil
	})
}

func textResult(s string) *sdkmcp.CallToolResult {
	return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: s}}}
}

// --- Tool 1: wa_brief (1-call status + daily catch-up) ---

type briefArgs struct {
	Hours           int  `json:"hours,omitempty" jsonschema:"Lookback hours (default 24, max 168)"`
	OnlyDirect      bool `json:"only_direct,omitempty" jsonschema:"Unreplied 1-on-1 DMs only"`
	MessagesPerChat *int `json:"messages_per_chat,omitempty" jsonschema:"Messages per chat (default 1, 0=none, max 10)"`
	Limit           int  `json:"limit,omitempty" jsonschema:"Max chats (default 8, max 50)"`
}

func (s *Service) regBrief(srv *sdkmcp.Server, mode string) {
	sdkmcp.AddTool[briefArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_brief",
		Description: "WhatsApp status + compact inbox brief (unreplied DMs, active groups, recent media).",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args briefArgs) (*sdkmcp.CallToolResult, any, error) {
		msgsPer := 1
		if args.MessagesPerChat != nil {
			msgsPer = *args.MessagesPerChat
		}
		txt, err := s.buildBriefText(ctx, mode, args.Hours, args.OnlyDirect, msgsPer, args.Limit)
		if err != nil {
			return nil, nil, err
		}
		return textResult(txt), nil, nil
	})
}

func (s *Service) buildBriefText(ctx context.Context, mode string, hours int, onlyDirect bool, msgsPerChat, limit int) (string, error) {
	snap := s.ctrl.Status()
	data, err := s.db.Brief(ctx, hours, onlyDirect, msgsPerChat, limit)
	if err != nil {
		return "", err
	}
	if hours <= 0 || hours > 168 {
		hours = 24
	}
	now := time.Now()
	phone := snap.Phone
	if phone == "" {
		phone = "-"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Status: %s | paired=%v connected=%v | mode=%s | phone=%s\n", snap.State, snap.Paired, snap.Connected, mode, phone)
	fmt.Fprintf(&b, "Synced: %d chats, %d msgs, %d contacts, %d blocked\n",
		data.Stats.Chats, data.Stats.Messages, data.Stats.Contacts, data.Stats.BlockedChats)
	if !snap.Paired {
		b.WriteString("Next: Call wa_pair for an inline QR code (or wa_pair(phone='<country+digits>') for an 8-digit code).\n")
	}

	if len(data.UnrepliedDirect) > 0 {
		fmt.Fprintf(&b, "\nUnreplied direct (%d):\n", len(data.UnrepliedDirect))
		for _, item := range data.UnrepliedDirect {
			unread := ""
			if item.Chat.UnreadCount > 0 {
				unread = fmt.Sprintf(", %d unread", item.Chat.UnreadCount)
			}
			fmt.Fprintf(&b, "- %s (wait %s%s):\n", fmtChatLabel(item.Chat.Name, item.Chat.JID), fmtWait(item.WaitingMinutes), unread)
			if len(item.RecentMessages) > 0 {
				for _, m := range item.RecentMessages {
					fmt.Fprintf(&b, "  %s\n", fmtCompactMsg(m, now, false, 180))
				}
			} else if item.Chat.LastMessageText != "" {
				fmt.Fprintf(&b, "  %s\n", db.RedactOTP(item.Chat.LastMessageText))
			}
		}
	} else {
		b.WriteString("\nUnreplied direct (0)\n")
	}

	if len(data.ActiveGroups) > 0 {
		fmt.Fprintf(&b, "\nActive groups (%dh, %d):\n", hours, len(data.ActiveGroups))
		for _, g := range data.ActiveGroups {
			part := ""
			if len(g.Participants) > 0 {
				part = " [" + strings.Join(g.Participants, ", ") + "]"
			}
			fmt.Fprintf(&b, "- %s (%d msgs%s):\n", fmtChatLabel(g.Chat.Name, g.Chat.JID), g.MessageCount, part)
			for _, m := range g.RecentMessages {
				fmt.Fprintf(&b, "  %s\n", fmtCompactMsg(m, now, false, 160))
			}
		}
	}

	if len(data.RecentMedia) > 0 {
		fmt.Fprintf(&b, "\nRecent media (%dh, %d):\n", hours, len(data.RecentMedia))
		for _, m := range data.RecentMedia {
			fmt.Fprintf(&b, "- %s\n", fmtCompactMsg(m, now, true, 160))
		}
	}
	return strings.TrimRight(b.String(), "\n"), nil
}

// --- Tool 2: wa_chat (1-call universal chat reader, digest, resolver & browser) ---

type chatArgs struct {
	Chat       string `json:"chat,omitempty" jsonschema:"Name, phone, JID, or @lid (omit to list chats)"`
	Query      string `json:"query,omitempty" jsonschema:"Filter chats by name/phone"`
	OnlyGroups bool   `json:"only_groups,omitempty" jsonschema:"Groups only"`
	OnlyDirect bool   `json:"only_direct,omitempty" jsonschema:"1-on-1 DMs only"`
	Hours      int    `json:"hours,omitempty" jsonschema:"Digest lookback hours"`
	After      string `json:"after,omitempty" jsonschema:"Start time ('24h', '7d', 'today', '2026-11-30')"`
	Before     string `json:"before,omitempty" jsonschema:"End time"`
	Limit      int    `json:"limit,omitempty" jsonschema:"Max items (default 25/20, max 150)"`
}

func (s *Service) regChat(srv *sdkmcp.Server) {
	sdkmcp.AddTool[chatArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_chat",
		Description: "Resolve name/phone/JID in `chat` and read messages, or omit `chat` to list/search chats.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args chatArgs) (*sdkmcp.CallToolResult, any, error) {
		now := time.Now()
		target := strings.TrimSpace(args.Chat)
		if target == "" {
			chats, err := s.db.ListChats(ctx, db.ListFilter{
				Query: args.Query, OnlyGroups: args.OnlyGroups, OnlyDirect: args.OnlyDirect, Limit: clamp(args.Limit, 20, 100),
			})
			if err != nil {
				return nil, nil, err
			}
			var contacts []db.Contact
			if strings.TrimSpace(args.Query) != "" {
				contacts, _ = s.db.ResolveContact(ctx, args.Query, 10)
			}
			var b strings.Builder
			fmt.Fprintf(&b, "Chats (%d):\n", len(chats))
			for _, c := range chats {
				tag := "DM"
				if c.IsGroup {
					tag = "group"
				}
				unread := ""
				if c.UnreadCount > 0 {
					unread = fmt.Sprintf(", unread:%d", c.UnreadCount)
				}
				who := "Them"
				if c.LastMessageFromMe {
					who = "Me"
				}
				prev := db.RedactOTP(truncateRunes(strings.TrimSpace(c.LastMessageText), 90))
				fmt.Fprintf(&b, "- %s [%s%s] [%s] %s: %s\n",
					fmtChatLabel(c.Name, c.JID), tag, unread, fmtCompactTime(c.LastMessageAt, now), who, prev)
			}
			if len(contacts) > 0 {
				fmt.Fprintf(&b, "\nContacts matching %q (%d):\n", args.Query, len(contacts))
				for _, ct := range contacts {
					fmt.Fprintf(&b, "- %s (%s)\n", ct.DisplayName(), ct.JID)
				}
			}
			return textResult(strings.TrimRight(b.String(), "\n")), nil, nil
		}

		if s.db.IsBlocked(target) {
			return nil, nil, fmt.Errorf("chat %q is blocked by privacy firewall", target)
		}
		exact, candidates := s.db.ResolveChat(target)
		if exact == nil && len(candidates) > 0 {
			return textResult(formatAmbiguous("chat", target, candidates, now)), nil, nil
		}
		if exact == nil {
			return nil, nil, fmt.Errorf("no chat or contact found matching %q", target)
		}
		if s.db.IsBlocked(exact.JID) {
			return nil, nil, fmt.Errorf("chat %q is blocked by privacy firewall", exact.JID)
		}

		var afterTS, beforeTS int64
		if args.Hours > 0 {
			afterTS = now.Add(-time.Duration(clamp(args.Hours, 1, 720)) * time.Hour).Unix()
		}
		if strings.TrimSpace(args.After) != "" {
			ts, err := db.ParseTimeSpec(args.After, now)
			if err != nil {
				return nil, nil, err
			}
			afterTS = ts
		}
		if strings.TrimSpace(args.Before) != "" {
			ts, err := db.ParseTimeSpec(args.Before, now)
			if err != nil {
				return nil, nil, err
			}
			beforeTS = ts
		}

		msgs, err := s.db.ReadThread(ctx, exact.JID, clamp(args.Limit, 25, 150), afterTS, beforeTS)
		if err != nil {
			return nil, nil, err
		}
		sum := s.db.ChatSummary(ctx, exact.JID)
		var b strings.Builder
		fmt.Fprintf(&b, "Chat: %s | total:%d | showing:%d\n", fmtChatLabel(exact.Name, exact.JID), sum.MessageCount, len(msgs))
		if exact.IsGroup && len(msgs) > 0 {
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
			if len(parts) > 0 {
				fmt.Fprintf(&b, "Participants: %s\n", strings.Join(parts, ", "))
			}
		}
		if len(msgs) == 0 {
			b.WriteString("\n(no messages in this range)")
		} else {
			b.WriteString("\n")
			for _, m := range msgs {
				b.WriteString(fmtCompactMsg(m, now, false, 0))
				b.WriteByte('\n')
			}
		}
		return textResult(strings.TrimRight(b.String(), "\n")), nil, nil
	})
}

// --- Tool 3: wa_search (1-call FTS5 + media/date/sender filters + optional context) ---

type searchArgs struct {
	Query           string `json:"query,omitempty" jsonschema:"FTS5 search keywords"`
	Chat            string `json:"chat,omitempty" jsonschema:"Chat name, phone, JID, or @lid"`
	Sender          string `json:"sender,omitempty" jsonschema:"Sender name or JID"`
	MsgType         string `json:"msg_type,omitempty" jsonschema:"text, voice_note, audio, document, image, video, link, poll, location"`
	After           string `json:"after,omitempty" jsonschema:"Start time ('7d', 'today', '2026-11-30')"`
	Before          string `json:"before,omitempty" jsonschema:"End time"`
	ContextMessages int    `json:"context_messages,omitempty" jsonschema:"Surrounding lines per hit (default 0, max 5)"`
	Limit           int    `json:"limit,omitempty" jsonschema:"Max hits (default 10, max 60)"`
}

func (s *Service) regSearch(srv *sdkmcp.Server) {
	sdkmcp.AddTool[searchArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_search",
		Description: "FTS5 search with chat, sender, msg_type, and date filters. Set context_messages=1..5 for surrounding lines.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args searchArgs) (*sdkmcp.CallToolResult, any, error) {
		now := time.Now()
		var chatJID string
		if c := strings.TrimSpace(args.Chat); c != "" {
			if s.db.IsBlocked(c) {
				return nil, nil, fmt.Errorf("chat %q is blocked by privacy firewall", c)
			}
			exact, candidates := s.db.ResolveChat(c)
			if exact == nil && len(candidates) > 0 {
				return textResult(formatAmbiguous("chat", c, candidates, now)), nil, nil
			}
			if exact == nil {
				return nil, nil, fmt.Errorf("no chat found matching %q", c)
			}
			chatJID = exact.JID
		}

		afterTS, err := db.ParseTimeSpec(args.After, now)
		if err != nil {
			return nil, nil, err
		}
		beforeTS, err := db.ParseTimeSpec(args.Before, now)
		if err != nil {
			return nil, nil, err
		}
		limit := args.Limit
		if limit <= 0 {
			limit = 10
		}
		rawHits, err := s.db.SearchMessages(ctx, db.SearchOptions{
			Query: args.Query, ChatJID: chatJID, Sender: args.Sender, MsgType: args.MsgType,
			AfterTS: afterTS, BeforeTS: beforeTS, ContextMessages: args.ContextMessages, Limit: limit,
		})
		if err != nil {
			return nil, nil, err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Search hits (%d):\n", len(rawHits))
		for i, h := range rawHits {
			fmt.Fprintf(&b, "%d. %s\n", i+1, fmtCompactMsg(h.Message, now, chatJID == "", 240))
			for _, m := range h.ContextBefore {
				fmt.Fprintf(&b, "   prev: %s\n", fmtCompactMsg(m, now, false, 140))
			}
			for _, m := range h.ContextAfter {
				fmt.Fprintf(&b, "   next: %s\n", fmtCompactMsg(m, now, false, 140))
			}
		}
		return textResult(strings.TrimRight(b.String(), "\n")), nil, nil
	})
}

// --- Tool 4: wa_send (1-call unambiguous send or emoji reaction) ---

type sendArgs struct {
	Chat       string `json:"chat" jsonschema:"Recipient name, phone, JID, or @lid"`
	Body       string `json:"body,omitempty" jsonschema:"Message text"`
	ReplyToID  string `json:"reply_to_id,omitempty" jsonschema:"Message ID to reply/react to"`
	ReactEmoji string `json:"react_emoji,omitempty" jsonschema:"Emoji reaction for reply_to_id"`
}

func (s *Service) regSend(srv *sdkmcp.Server) {
	sdkmcp.AddTool[sendArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_send",
		Description: "Send message or emoji reaction (refuses if ambiguous). Confirm recipient & wording first.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: boolPtr(true), OpenWorldHint: boolPtr(true)},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args sendArgs) (*sdkmcp.CallToolResult, any, error) {
		target := strings.TrimSpace(args.Chat)
		if target == "" {
			return nil, nil, fmt.Errorf("chat is required")
		}
		if s.db.IsBlocked(target) {
			return nil, nil, fmt.Errorf("chat %q is blocked by privacy firewall", target)
		}
		exact, candidates := s.db.ResolveChat(target)
		if exact == nil && len(candidates) > 0 {
			return textResult("Ambiguous recipient — NOT sent.\n" + formatAmbiguous("recipient", target, candidates, time.Now())), nil, nil
		}
		if exact == nil {
			return nil, nil, fmt.Errorf("no recipient found matching %q (pass full phone with country code or JID)", target)
		}
		if s.db.IsBlocked(exact.JID) {
			return nil, nil, fmt.Errorf("chat %q is blocked by privacy firewall", exact.JID)
		}
		if err := s.checkRateLimit(); err != nil {
			return nil, nil, err
		}

		if emoji := strings.TrimSpace(args.ReactEmoji); emoji != "" {
			msgID, err := s.ctrl.SendReaction(ctx, exact.JID, args.ReplyToID, emoji)
			if err != nil {
				return nil, nil, err
			}
			return textResult(fmt.Sprintf("Reacted %s in %s to %s (id:%s)", emoji, fmtChatLabel(exact.Name, exact.JID), args.ReplyToID, msgID)), nil, nil
		}

		msgID, err := s.ctrl.SendText(ctx, exact.JID, args.Body, args.ReplyToID)
		if err != nil {
			return nil, nil, err
		}
		return textResult(fmt.Sprintf("Sent to %s (id:%s)", fmtChatLabel(exact.Name, exact.JID), msgID)), nil, nil
	})
}

// --- Tool 5: wa_pair (inline PNG + compact Unicode QR or 8-digit phone code) ---

type pairArgs struct {
	Phone string `json:"phone,omitempty" jsonschema:"Phone digits with country code (e.g. 919876543210) for 8-digit code"`
	Reset bool   `json:"reset,omitempty" jsonschema:"Unlink session first"`
}

func (s *Service) regPair(srv *sdkmcp.Server) {
	sdkmcp.AddTool[pairArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_pair",
		Description: "Link WhatsApp in chat via PNG + text QR or 8-digit phone code.",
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
	Chat   string `json:"chat,omitempty" jsonschema:"Chat name, phone, JID, or @lid"`
}

func (s *Service) regFirewall(srv *sdkmcp.Server) {
	sdkmcp.AddTool[firewallArgs, any](srv, &sdkmcp.Tool{
		Name:        "wa_firewall",
		Description: "Privacy firewall in chat: list, block, or unblock a chat by name, phone, or JID.",
		Annotations: &sdkmcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: boolPtr(false), OpenWorldHint: boolPtr(false)},
	}, func(ctx context.Context, _ *sdkmcp.CallToolRequest, args firewallArgs) (*sdkmcp.CallToolResult, any, error) {
		action := strings.ToLower(strings.TrimSpace(args.Action))
		if action == "" {
			action = "list"
		}
		var statusLine string
		switch action {
		case "list":
			statusLine = "Firewall status:"
		case "block", "unblock":
			c := strings.TrimSpace(args.Chat)
			if c == "" {
				return nil, nil, fmt.Errorf("chat is required for %q", action)
			}
			var resolvedJID string
			if action == "unblock" && strings.Contains(c, "@") {
				resolvedJID = s.db.ResolveLID(c)
			} else if action == "unblock" {
				blockedList, _ := s.db.BlockedChats(ctx)
				cLow := strings.ToLower(c)
				for _, b := range blockedList {
					if strings.EqualFold(b.JID, c) || strings.EqualFold(b.Name, c) || strings.Contains(strings.ToLower(b.Name), cLow) || (b.Phone != "" && strings.Contains(b.Phone, c)) {
						resolvedJID = b.JID
						break
					}
				}
				if resolvedJID == "" {
					return nil, nil, fmt.Errorf("no blocked chat found matching %q", c)
				}
			} else {
				exact, candidates := s.db.ResolveChat(c)
				if exact == nil && len(candidates) > 0 {
					return textResult(formatAmbiguous("chat", c, candidates, time.Now())), nil, nil
				}
				if exact == nil {
					return nil, nil, fmt.Errorf("no chat found matching %q", c)
				}
				resolvedJID = exact.JID
			}
			if err := s.db.SetChatBlocked(ctx, resolvedJID, action == "block"); err != nil {
				return nil, nil, err
			}
			if action == "block" {
				statusLine = fmt.Sprintf("Blocked %s", resolvedJID)
			} else {
				statusLine = fmt.Sprintf("Unblocked %s", resolvedJID)
			}
		default:
			return nil, nil, fmt.Errorf("unknown action %q (expected list, block, or unblock)", action)
		}
		blocked, err := s.db.BlockedChats(ctx)
		if err != nil {
			return nil, nil, err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%s\nBlocked chats (%d):", statusLine, len(blocked))
		for _, ch := range blocked {
			fmt.Fprintf(&b, "\n- %s", fmtChatLabel(ch.Name, ch.JID))
		}
		return textResult(b.String()), nil, nil
	})
}

func (s *Service) checkRateLimit() error {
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
	if len(kept) >= 15 {
		s.sends = kept
		return fmt.Errorf("hourly send cap reached (15/hr)")
	}
	s.sends = append(kept, now)
	s.lastSend = now
	return nil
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

func ReadResource(ctx context.Context, mcpURL, token, uri string) (string, error) {
	cCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	sess, err := connectClient(cCtx, mcpURL, token)
	if err != nil {
		return "", err
	}
	defer func() { _ = sess.Close() }()
	res, err := sess.ReadResource(cCtx, &sdkmcp.ReadResourceParams{URI: uri})
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for _, c := range res.Contents {
		b.WriteString(c.Text)
	}
	return b.String(), nil
}

func RunStdioProxy(ctx context.Context, resolveEndpoint func() string, ensureDaemon func() (string, error), refreshToken func() string, token string, in io.Reader, out io.Writer) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return fmt.Errorf("token is required")
	}
	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        8,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     90 * time.Second,
		},
	}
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
		if err == nil && resp.StatusCode == http.StatusUnauthorized && refreshToken != nil {
			if newTok := strings.TrimSpace(refreshToken()); newTok != "" && newTok != token {
				token = newTok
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

func fmtCompactTime(ts int64, now time.Time) string {
	if ts <= 0 {
		return "-"
	}
	t := time.Unix(ts, 0).In(now.Location())
	ny, nm, nd := now.Date()
	ty, tm, td := t.Date()
	if ny == ty && nm == tm && nd == td {
		return t.Format("15:04")
	}
	if ts <= now.Unix() && now.Sub(t) < 6*24*time.Hour {
		return t.Format("Mon 15:04")
	}
	if ny == ty {
		return t.Format("Jan 2 15:04")
	}
	return t.Format("2006-01-02 15:04")
}

func fmtWait(mins int64) string {
	if mins < 60 {
		return fmt.Sprintf("%dm", mins)
	}
	if mins < 24*60 {
		return fmt.Sprintf("%dh", mins/60)
	}
	return fmt.Sprintf("%dd", mins/(24*60))
}

func fmtChatLabel(name, jid string) string {
	if name == "" || name == jid {
		return jid
	}
	return name + " (" + jid + ")"
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "..."
}

func fmtCompactMsg(m db.Message, now time.Time, includeChat bool, maxRunes int) string {
	sender := m.SenderName
	if m.FromMe {
		sender = "Me"
	} else if sender == "" {
		sender = m.SenderJID
	}

	body := db.RedactOTP(strings.ReplaceAll(strings.TrimSpace(m.Body), "\n", " "))
	capText := db.RedactOTP(strings.ReplaceAll(strings.TrimSpace(m.MediaCaption), "\n", " "))
	trans := db.RedactOTP(strings.ReplaceAll(strings.TrimSpace(m.Transcript), "\n", " "))

	var content string
	if m.MsgType != "" && m.MsgType != "text" {
		switch m.MsgType {
		case "document":
			if m.MediaFilename != "" {
				content = "[document: " + m.MediaFilename + "]"
			} else {
				content = "[document]"
			}
		default:
			if body != "" {
				content = body
			} else {
				content = "[" + m.MsgType + "]"
			}
		}
		if capText != "" {
			content += " " + capText
		}
		if trans != "" {
			content += " " + trans
		}
	} else {
		content = body
		if content == "" && capText != "" {
			content = capText
		}
		if content == "" {
			content = "[empty]"
		}
	}
	content = truncateRunes(content, maxRunes)

	var b strings.Builder
	b.WriteByte('[')
	b.WriteString(fmtCompactTime(m.Timestamp, now))
	b.WriteString("] ")
	b.WriteString(sender)
	if includeChat {
		b.WriteString(" in ")
		b.WriteString(fmtChatLabel(m.ChatName, m.ChatJID))
	}
	b.WriteString(": ")
	b.WriteString(content)
	if m.ReplyToID != "" {
		b.WriteString(" (reply:")
		b.WriteString(m.ReplyToID)
		b.WriteByte(')')
	}
	b.WriteString(" (id:")
	b.WriteString(m.ID)
	b.WriteByte(')')
	return b.String()
}

func formatAmbiguous(kind, query string, candidates []db.Chat, now time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Ambiguous %s %q — specify exact JID or full name:\n", kind, query)
	for _, c := range candidates {
		phone := c.Phone
		if phone == "" {
			phone = "-"
		}
		fmt.Fprintf(&b, "- %s | phone:%s | last:%s\n", fmtChatLabel(c.Name, c.JID), phone, fmtCompactTime(c.LastMessageAt, now))
	}
	return strings.TrimRight(b.String(), "\n")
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
