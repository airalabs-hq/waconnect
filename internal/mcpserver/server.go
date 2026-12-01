package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/airalabs-hq/waconnect/internal/config"
	"github.com/airalabs-hq/waconnect/internal/policy"
	"github.com/airalabs-hq/waconnect/internal/store"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

type contextKey string

const agentCtxKey contextKey = "waconnect_agent"

// Service owns the MCP tool registry and produces per-agent scoped MCP servers.
type Service struct {
	store  *store.Store
	policy *policy.Engine
	ctrl   wa.Controller
}

func New(st *store.Store, pol *policy.Engine, ctrl wa.Controller) *Service {
	return &Service{
		store:  st,
		policy: pol,
		ctrl:   ctrl,
	}
}

func boolPtr(v bool) *bool { return &v }

// HTTPHandler returns an authenticated Streamable HTTP handler for `/mcp`.
// Every request MUST carry a valid per-agent `Authorization: Bearer wac_...` token.
func (s *Service) HTTPHandler() http.Handler {
	streamHandler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		ag, _ := r.Context().Value(agentCtxKey).(*store.Agent)
		return s.BuildServerForAgent(ag)
	}, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
	})

	crossOrigin := http.NewCrossOriginProtection()
	protected := crossOrigin.Handler(streamHandler)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawToken := extractBearerToken(r)
		if rawToken == "" {
			writeJSONError(w, http.StatusUnauthorized, "missing Authorization: Bearer <agent_token> header")
			return
		}
		ag, err := s.store.AuthenticateAgent(r.Context(), rawToken)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "authentication error")
			return
		}
		if ag == nil {
			writeJSONError(w, http.StatusUnauthorized, "invalid or revoked agent token")
			return
		}
		ctx := context.WithValue(r.Context(), agentCtxKey, ag)
		protected.ServeHTTP(w, r.WithContext(ctx))
	})
}

func extractBearerToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": msg})
}

// BuildServerForAgent constructs a scoped MCP server containing ONLY the tools allowed for this agent.
func (s *Service) BuildServerForAgent(ag *store.Agent) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "waconnect",
		Version: config.AppVersion,
	}, &mcp.ServerOptions{
		Instructions: "100% pure-MCP local-first WhatsApp gateway. If WhatsApp is unpaired, call wa_pair to show the scannable QR code (or 8-digit phone pairing code) directly in chat. Always resolve contact/chat JIDs via wa_resolve_contact or wa_list_chats before reading or sending, and confirm recipient + exact message wording with the user in chat before calling wa_send_message.",
	})

	if ag == nil {
		return srv
	}

	s.registerStatusTool(srv, ag)
	s.registerUnrepliedTool(srv, ag)
	s.registerListChatsTool(srv, ag)
	s.registerReadThreadTool(srv, ag)
	s.registerSearchTool(srv, ag)
	s.registerGroupDigestTool(srv, ag)
	s.registerResolveContactTool(srv, ag)

	if s.policy.CanManage(ag) {
		s.registerPairTool(srv, ag)
		s.registerFirewallTool(srv, ag)
	}
	if s.policy.CanDirectSend(ag) {
		s.registerSendMessageTool(srv, ag)
	}
	return srv
}

// --- Tool 1: wa_status ---

type statusArgs struct{}

type statusOut struct {
	State          string      `json:"state"`
	Paired         bool        `json:"paired"`
	Connected      bool        `json:"connected"`
	Phone          string      `json:"phone,omitempty"`
	PushName       string      `json:"push_name,omitempty"`
	AgentName      string      `json:"agent_name"`
	AgentMode      string      `json:"agent_mode"`
	RedactOTP      bool        `json:"redact_otp"`
	AllowlistCount int         `json:"allowlist_count"`
	BlocklistCount int         `json:"blocklist_count"`
	Stats          store.Stats `json:"stats"`
	NextStep       string      `json:"next_step,omitempty"`
}

func (s *Service) registerStatusTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_status",
		Description: "Check WhatsApp connection status, local sync counts, and this agent's active permission scope.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ statusArgs) (*mcp.CallToolResult, statusOut, error) {
		snap := s.ctrl.Status()
		stats, _ := s.store.GetStats(ctx)
		out := statusOut{
			State:          snap.State,
			Paired:         snap.Paired,
			Connected:      snap.Connected,
			Phone:          snap.Phone,
			PushName:       snap.PushName,
			AgentName:      ag.Name,
			AgentMode:      ag.Mode,
			RedactOTP:      ag.RedactOTP,
			AllowlistCount: len(ag.Allowlist),
			BlocklistCount: len(ag.Blocklist),
			Stats:          stats,
		}
		if !snap.Paired {
			out.NextStep = "WhatsApp is not linked yet. Call wa_pair to show a scannable QR code right in chat (or pass phone='<countrycode+number>' to wa_pair for an 8-digit pairing code)."
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_status",
			Summary: fmt.Sprintf("state=%s chats=%d", snap.State, stats.Chats), Allowed: true,
		})
		return nil, out, nil
	})
}

// --- Tool 2: wa_pair ---

type pairArgs struct {
	Phone string `json:"phone,omitempty" jsonschema:"Optional international phone number with country code (digits only, e.g. 919876543210) to generate an 8-digit pairing code instead of a QR code"`
	Reset bool   `json:"reset,omitempty" jsonschema:"If true, unlink any existing WhatsApp session and start a fresh pairing flow"`
}

func (s *Service) registerPairTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool[pairArgs, any](srv, &mcp.Tool{
		Name:        "wa_pair",
		Description: "Link WhatsApp directly in chat. Returns an inline scannable QR code image (plus compact text QR) or an 8-digit phone pairing code if phone is provided.",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(false),
			OpenWorldHint:   boolPtr(false),
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args pairArgs) (*mcp.CallToolResult, any, error) {
		phone := strings.TrimSpace(args.Phone)
		if args.Reset {
			if err := s.ctrl.ResetSession(ctx, phone == ""); err != nil {
				s.store.LogAudit(ctx, store.AuditEntry{
					AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
					Summary: "reset failed: " + err.Error(), Allowed: false,
				})
				return nil, nil, err
			}
		}

		snap := s.ctrl.Status()
		if snap.Paired && !args.Reset {
			msg := fmt.Sprintf("WhatsApp is already paired (%s, JID: %s). Pass reset=true to wa_pair if you want to unlink and pair a different account.", snap.Phone, snap.JID)
			if snap.PushName != "" {
				msg = fmt.Sprintf("WhatsApp is already paired as %s (%s, JID: %s). Pass reset=true to wa_pair if you want to unlink and pair a different account.", snap.PushName, snap.Phone, snap.JID)
			}
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
				Summary: "already paired", Allowed: true,
			})
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: msg}},
			}, nil, nil
		}

		if phone != "" {
			code, err := s.ctrl.PairWithPhone(ctx, phone)
			if err != nil {
				s.store.LogAudit(ctx, store.AuditEntry{
					AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
					Summary: "phone pairing failed: " + err.Error(), Allowed: false,
				})
				return nil, nil, err
			}
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
				Summary: "generated 8-digit phone pairing code", Allowed: true,
			})
			txt := fmt.Sprintf("WhatsApp 8-digit pairing code: **%s**\n\nOn your phone: open **WhatsApp → Settings → Linked Devices → Link a Device → Link with phone number instead** and enter `%s`.\nCall `wa_status` once you enter the code to confirm the connection.", code, code)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: txt}},
			}, nil, nil
		}

		if len(snap.QRPNG) == 0 && snap.QRASCII == "" {
			_ = s.ctrl.RestartPairing(ctx)
			snap = s.ctrl.WaitForQR(ctx, 8*time.Second)
		}

		if snap.Paired {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
				Summary: "paired during wait", Allowed: true,
			})
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("WhatsApp paired successfully (%s).", snap.Phone)}},
			}, nil, nil
		}

		if len(snap.QRPNG) == 0 && snap.QRASCII == "" {
			errMsg := snap.LastError
			if errMsg == "" {
				errMsg = "timed out waiting for WhatsApp QR code; retry wa_pair or pass phone='<countrycode+number>' for an 8-digit pairing code"
			}
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
				Summary: errMsg, Allowed: false,
			})
			return nil, nil, fmt.Errorf("%s", errMsg)
		}

		var content []mcp.Content
		if len(snap.QRPNG) > 0 {
			content = append(content, &mcp.ImageContent{
				Data:     snap.QRPNG,
				MIMEType: "image/png",
			})
		}

		var txt strings.Builder
		txt.WriteString("Open **WhatsApp → Settings → Linked Devices → Link a Device** on your phone and scan the QR code above.\n\n")
		if snap.QRASCII != "" {
			txt.WriteString("If your chat client does not render images, scan this compact text QR instead:\n```text\n")
			txt.WriteString(snap.QRASCII)
			if !strings.HasSuffix(snap.QRASCII, "\n") {
				txt.WriteString("\n")
			}
			txt.WriteString("```\n\n")
		}
		txt.WriteString("Prefer a code instead of scanning? Call `wa_pair(phone=\"<countrycode+number>\")` for an 8-digit pairing code. Once scanned, call `wa_status` to confirm.")

		content = append(content, &mcp.TextContent{Text: txt.String()})
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_pair",
			Summary: "returned inline QR code", Allowed: true,
		})
		return &mcp.CallToolResult{Content: content}, nil, nil
	})
}

// --- Tool 3: wa_unreplied ---

type unrepliedArgs struct {
	OnlyDirect bool `json:"only_direct,omitempty" jsonschema:"If true, exclude group chats and return only 1-on-1 direct chats waiting on a reply"`
	Limit      int  `json:"limit,omitempty" jsonschema:"Maximum number of unreplied chats to return (default 20, max 100)"`
}

type chatsOut struct {
	Count int          `json:"count"`
	Chats []store.Chat `json:"chats"`
}

func (s *Service) registerUnrepliedTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_unreplied",
		Description: "Return recent non-archived chats where the latest message is from someone else (waiting on your reply). Respects chat privacy blocklists and OTP redaction.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args unrepliedArgs) (*mcp.CallToolResult, chatsOut, error) {
		limit := clampLimit(args.Limit, 20, 100)
		chats, err := s.store.ListChats(ctx, store.ListChatsFilter{
			OnlyDirect:    args.OnlyDirect,
			OnlyUnreplied: true,
			Limit:         limit * 2,
		})
		if err != nil {
			return nil, chatsOut{}, err
		}
		filtered := s.policy.FilterChats(ctx, ag, chats)
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_unreplied",
			Summary: fmt.Sprintf("returned %d unreplied chats", len(filtered)), Allowed: true,
		})
		return nil, chatsOut{Count: len(filtered), Chats: filtered}, nil
	})
}

// --- Tool 4: wa_list_chats ---

type listChatsArgs struct {
	Query      string `json:"query,omitempty" jsonschema:"Optional substring filter on chat name, phone number, or JID"`
	OnlyGroups bool   `json:"only_groups,omitempty" jsonschema:"Return only group chats"`
	OnlyDirect bool   `json:"only_direct,omitempty" jsonschema:"Return only 1-on-1 direct chats"`
	Limit      int    `json:"limit,omitempty" jsonschema:"Maximum chats to return (default 25, max 100)"`
}

func (s *Service) registerListChatsTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_list_chats",
		Description: "List recent WhatsApp chats ordered by last activity, with optional name/phone query or group/direct filter.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args listChatsArgs) (*mcp.CallToolResult, chatsOut, error) {
		limit := clampLimit(args.Limit, 25, 100)
		chats, err := s.store.ListChats(ctx, store.ListChatsFilter{
			Query:      args.Query,
			OnlyGroups: args.OnlyGroups,
			OnlyDirect: args.OnlyDirect,
			Limit:      limit * 2,
		})
		if err != nil {
			return nil, chatsOut{}, err
		}
		filtered := s.policy.FilterChats(ctx, ag, chats)
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_list_chats",
			Summary: fmt.Sprintf("query=%q returned=%d", args.Query, len(filtered)), Allowed: true,
		})
		return nil, chatsOut{Count: len(filtered), Chats: filtered}, nil
	})
}

// --- Tool 5: wa_read_thread ---

type readThreadArgs struct {
	ChatJID         string `json:"chat_jid" jsonschema:"Canonical chat JID (e.g. 919876543210@s.whatsapp.net or 120363...@g.us) from wa_list_chats or wa_resolve_contact"`
	Limit           int    `json:"limit,omitempty" jsonschema:"Number of messages to fetch (default 30, max 150)"`
	BeforeTimestamp int64  `json:"before_timestamp,omitempty" jsonschema:"Optional Unix timestamp cursor to paginate older messages"`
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

type threadOut struct {
	ChatJID  string         `json:"chat_jid"`
	ChatName string         `json:"chat_name"`
	Count    int            `json:"count"`
	Messages []formattedMsg `json:"messages"`
}

func (s *Service) registerReadThreadTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_read_thread",
		Description: "Read recent messages in a specific WhatsApp chat in chronological order (oldest to newest), with OTP redaction and resolved sender names.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args readThreadArgs) (*mcp.CallToolResult, threadOut, error) {
		chatJID := s.store.ResolveLID(ctx, strings.TrimSpace(args.ChatJID))
		if err := s.policy.CanAccessChat(ctx, ag, chatJID); err != nil {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_read_thread", ChatJID: chatJID,
				Summary: err.Error(), Allowed: false,
			})
			return nil, threadOut{}, err
		}

		limit := clampLimit(args.Limit, 30, 150)
		msgs, err := s.store.ReadThread(ctx, chatJID, limit, args.BeforeTimestamp)
		if err != nil {
			return nil, threadOut{}, err
		}
		msgs = s.policy.FilterMessages(ctx, ag, msgs)
		chatName := ""
		if ch, _ := s.store.GetChat(ctx, chatJID); ch != nil {
			chatName = ch.Name
		}

		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_read_thread", ChatJID: chatJID,
			Summary: fmt.Sprintf("read %d messages", len(msgs)), Allowed: true,
		})
		return nil, threadOut{
			ChatJID:  chatJID,
			ChatName: chatName,
			Count:    len(msgs),
			Messages: formatMessages(msgs, false),
		}, nil
	})
}

// --- Tool 6: wa_search ---

type searchArgs struct {
	Query   string `json:"query" jsonschema:"Full-text search query across message bodies, captions, and voice transcripts"`
	ChatJID string `json:"chat_jid,omitempty" jsonschema:"Optional chat JID to scope search to a single conversation"`
	Limit   int    `json:"limit,omitempty" jsonschema:"Max matching messages to return (default 20, max 80)"`
}

type searchOut struct {
	Query   string         `json:"query"`
	Count   int            `json:"count"`
	Results []formattedMsg `json:"results"`
}

func (s *Service) registerSearchTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_search",
		Description: "Instant local full-text search (SQLite FTS5) across synced WhatsApp messages, media captions, and transcripts.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args searchArgs) (*mcp.CallToolResult, searchOut, error) {
		q := strings.TrimSpace(args.Query)
		if q == "" {
			return nil, searchOut{}, fmt.Errorf("query is required")
		}
		chatJID := strings.TrimSpace(args.ChatJID)
		if chatJID != "" {
			chatJID = s.store.ResolveLID(ctx, chatJID)
			if err := s.policy.CanAccessChat(ctx, ag, chatJID); err != nil {
				s.store.LogAudit(ctx, store.AuditEntry{
					AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_search", ChatJID: chatJID,
					Summary: err.Error(), Allowed: false,
				})
				return nil, searchOut{}, err
			}
		}

		limit := clampLimit(args.Limit, 20, 80)
		raw, err := s.store.SearchMessages(ctx, q, chatJID, limit*2)
		if err != nil {
			return nil, searchOut{}, err
		}
		filtered := s.policy.FilterMessages(ctx, ag, raw)
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_search", ChatJID: chatJID,
			Summary: fmt.Sprintf("query=%q hits=%d", q, len(filtered)), Allowed: true,
		})
		return nil, searchOut{Query: q, Count: len(filtered), Results: formatMessages(filtered, true)}, nil
	})
}

// --- Tool 7: wa_group_digest ---

type groupDigestArgs struct {
	ChatJID     string `json:"chat_jid" jsonschema:"Group or chat JID to gather a recent digest slice from"`
	Hours       int    `json:"hours,omitempty" jsonschema:"Lookback window in hours (default 24, max 168)"`
	MaxMessages int    `json:"max_messages,omitempty" jsonschema:"Cap on messages returned to stay token-efficient (default 80, max 200)"`
}

type groupDigestOut struct {
	ChatJID            string         `json:"chat_jid"`
	ChatName           string         `json:"chat_name"`
	WindowHours        int            `json:"window_hours"`
	MessageCount       int            `json:"message_count"`
	ActiveParticipants []string       `json:"active_participants"`
	Messages           []formattedMsg `json:"messages"`
}

func (s *Service) registerGroupDigestTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_group_digest",
		Description: "Fetch a token-bounded digest slice of a chat or group over the last N hours along with active participants.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args groupDigestArgs) (*mcp.CallToolResult, groupDigestOut, error) {
		chatJID := s.store.ResolveLID(ctx, strings.TrimSpace(args.ChatJID))
		if err := s.policy.CanAccessChat(ctx, ag, chatJID); err != nil {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_group_digest", ChatJID: chatJID,
				Summary: err.Error(), Allowed: false,
			})
			return nil, groupDigestOut{}, err
		}

		hours := clampLimit(args.Hours, 24, 168)
		maxMsgs := clampLimit(args.MaxMessages, 80, 200)
		since := time.Now().Add(-time.Duration(hours) * time.Hour).Unix()
		msgs, err := s.store.ReadThreadSince(ctx, chatJID, since, maxMsgs)
		if err != nil {
			return nil, groupDigestOut{}, err
		}
		msgs = s.policy.FilterMessages(ctx, ag, msgs)

		seen := map[string]bool{}
		var participants []string
		for _, m := range msgs {
			name := m.SenderName
			if name == "" {
				name = m.SenderJID
			}
			if name != "" && !seen[name] {
				seen[name] = true
				participants = append(participants, name)
			}
		}

		chatName := ""
		if ch, _ := s.store.GetChat(ctx, chatJID); ch != nil {
			chatName = ch.Name
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_group_digest", ChatJID: chatJID,
			Summary: fmt.Sprintf("hours=%d msgs=%d", hours, len(msgs)), Allowed: true,
		})
		return nil, groupDigestOut{
			ChatJID:            chatJID,
			ChatName:           chatName,
			WindowHours:        hours,
			MessageCount:       len(msgs),
			ActiveParticipants: participants,
			Messages:           formatMessages(msgs, false),
		}, nil
	})
}

// --- Tool 8: wa_resolve_contact ---

type resolveContactArgs struct {
	Query string `json:"query" jsonschema:"Name, phone number, JID, or @lid to resolve"`
	Limit int    `json:"limit,omitempty" jsonschema:"Max matches to return (default 10, max 25)"`
}

type resolveContactOut struct {
	Count    int             `json:"count"`
	Contacts []store.Contact `json:"contacts"`
}

func (s *Service) registerResolveContactTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_resolve_contact",
		Description: "Resolve a contact or group name, phone number, or @lid into canonical WhatsApp JIDs before reading or sending messages.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args resolveContactArgs) (*mcp.CallToolResult, resolveContactOut, error) {
		limit := clampLimit(args.Limit, 10, 25)
		contacts, err := s.store.ResolveContact(ctx, args.Query, limit*2)
		if err != nil {
			return nil, resolveContactOut{}, err
		}
		var allowed []store.Contact
		for _, c := range contacts {
			if err := s.policy.CanAccessChat(ctx, ag, c.JID); err == nil {
				allowed = append(allowed, c)
				if len(allowed) >= limit {
					break
				}
			}
		}
		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_resolve_contact",
			Summary: fmt.Sprintf("query=%q matches=%d", args.Query, len(allowed)), Allowed: true,
		})
		return nil, resolveContactOut{Count: len(allowed), Contacts: allowed}, nil
	})
}

// --- Tool 9: wa_firewall ---

type firewallArgs struct {
	Action  string `json:"action" jsonschema:"Action to perform: list, block, or unblock"`
	ChatJID string `json:"chat_jid,omitempty" jsonschema:"Chat JID to block or unblock (required for block/unblock)"`
}

type firewallOut struct {
	Action         string       `json:"action"`
	ChatJID        string       `json:"chat_jid,omitempty"`
	BlockedChats   []store.Chat `json:"blocked_chats"`
	RedactOTP      bool         `json:"redact_otp"`
	AgentAllowlist []string     `json:"agent_allowlist"`
	AgentBlocklist []string     `json:"agent_blocklist"`
}

func (s *Service) registerFirewallTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_firewall",
		Description: "Manage the local privacy firewall directly from chat: list blocked chats, or block/unblock a specific chat JID so AI agents cannot read or message it.",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(false),
			OpenWorldHint:   boolPtr(false),
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args firewallArgs) (*mcp.CallToolResult, firewallOut, error) {
		action := strings.ToLower(strings.TrimSpace(args.Action))
		if action == "" {
			action = "list"
		}
		chatJID := s.store.ResolveLID(ctx, strings.TrimSpace(args.ChatJID))

		switch action {
		case "list":
			// No mutation.
		case "block", "unblock":
			if chatJID == "" {
				return nil, firewallOut{}, fmt.Errorf("chat_jid is required for action %q", action)
			}
			blocked := action == "block"
			if err := s.store.SetChatBlocked(ctx, chatJID, blocked); err != nil {
				return nil, firewallOut{}, err
			}
		default:
			return nil, firewallOut{}, fmt.Errorf("unknown action %q (expected list, block, or unblock)", action)
		}

		allChats, err := s.store.ListChats(ctx, store.ListChatsFilter{
			IncludeBlocked: true,
			Limit:          200,
		})
		if err != nil {
			return nil, firewallOut{}, err
		}
		var blockedList []store.Chat
		for _, c := range allChats {
			if c.Blocked {
				blockedList = append(blockedList, c)
			}
		}
		if blockedList == nil {
			blockedList = []store.Chat{}
		}

		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_firewall", ChatJID: chatJID,
			Summary: fmt.Sprintf("action=%s blocked_count=%d", action, len(blockedList)), Allowed: true,
		})
		return nil, firewallOut{
			Action:         action,
			ChatJID:        chatJID,
			BlockedChats:   blockedList,
			RedactOTP:      ag.RedactOTP,
			AgentAllowlist: ag.Allowlist,
			AgentBlocklist: ag.Blocklist,
		}, nil
	})
}

// --- Tool 10: wa_send_message ---

type sendMessageArgs struct {
	ChatJID   string `json:"chat_jid" jsonschema:"Target chat JID"`
	Body      string `json:"body" jsonschema:"Message text to send"`
	ReplyToID string `json:"reply_to_id,omitempty" jsonschema:"Optional message ID to quote-reply to"`
}

type sendMessageOut struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
	Status    string `json:"status"`
}

func (s *Service) registerSendMessageTool(srv *mcp.Server, ag *store.Agent) {
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "wa_send_message",
		Description: "Send a WhatsApp text message (with optional quote-reply). Always show the recipient and exact message text to the user and get confirmation in chat before calling this tool.",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(true),
			OpenWorldHint:   boolPtr(true),
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args sendMessageArgs) (*mcp.CallToolResult, sendMessageOut, error) {
		chatJID := s.store.ResolveLID(ctx, strings.TrimSpace(args.ChatJID))
		if err := s.policy.CanAccessChat(ctx, ag, chatJID); err != nil {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_send_message", ChatJID: chatJID,
				Summary: err.Error(), Allowed: false,
			})
			return nil, sendMessageOut{}, err
		}
		if err := s.policy.CheckDirectSendRate(ag); err != nil {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_send_message", ChatJID: chatJID,
				Summary: err.Error(), Allowed: false,
			})
			return nil, sendMessageOut{}, err
		}

		msgID, err := s.ctrl.SendText(ctx, chatJID, args.Body, args.ReplyToID)
		if err != nil {
			s.store.LogAudit(ctx, store.AuditEntry{
				AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_send_message", ChatJID: chatJID,
				Summary: "send failed: " + err.Error(), Allowed: false,
			})
			return nil, sendMessageOut{}, err
		}

		s.store.LogAudit(ctx, store.AuditEntry{
			AgentID: ag.ID, AgentName: ag.Name, Tool: "wa_send_message", ChatJID: chatJID,
			Summary: fmt.Sprintf("sent msg %s (%d chars)", msgID, len(args.Body)), Allowed: true,
		})
		return nil, sendMessageOut{
			MessageID: msgID,
			ChatJID:   chatJID,
			Status:    "sent",
		}, nil
	})
}

func formatMessages(msgs []store.Message, includeChat bool) []formattedMsg {
	out := make([]formattedMsg, 0, len(msgs))
	for _, m := range msgs {
		sender := m.SenderName
		if m.FromMe {
			sender = "Me"
		} else if sender == "" {
			sender = m.SenderJID
		}
		fm := formattedMsg{
			ID:         m.ID,
			Time:       time.Unix(m.Timestamp, 0).Format(time.RFC3339),
			Timestamp:  m.Timestamp,
			Sender:     sender,
			FromMe:     m.FromMe,
			Type:       m.MsgType,
			Text:       m.Body,
			Caption:    m.MediaCaption,
			Filename:   m.MediaFilename,
			Transcript: m.Transcript,
			ReplyToID:  m.ReplyToID,
		}
		if includeChat {
			fm.ChatJID = m.ChatJID
			fm.ChatName = m.ChatName
		}
		out = append(out, fm)
	}
	return out
}

func clampLimit(val, def, max int) int {
	if val <= 0 {
		return def
	}
	if val > max {
		return max
	}
	return val
}
