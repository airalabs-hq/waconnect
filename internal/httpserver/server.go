package httpserver

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/airalabs-hq/waconnect/internal/config"
	"github.com/airalabs-hq/waconnect/internal/mcpserver"
	"github.com/airalabs-hq/waconnect/internal/store"
	"github.com/airalabs-hq/waconnect/internal/wa"
)

// Server serves the minimal pure-MCP local HTTP daemon:
//   - /mcp        : Authenticated Streamable HTTP MCP (per-agent Bearer token + DNS-rebinding guard)
//   - /healthz    : Minimal unauthenticated liveness check (no PII or chat data)
//   - /api/*      : X-Admin-Key authenticated local CLI control plane
type Server struct {
	cfg      *config.Config
	adminKey string
	store    *store.Store
	waCtrl   wa.Controller
	mcpSvc   *mcpserver.Service
	mux      *http.ServeMux
}

func New(cfg *config.Config, adminKey string, st *store.Store, waCtrl wa.Controller, mcpSvc *mcpserver.Service) *Server {
	s := &Server{
		cfg:      cfg,
		adminKey: adminKey,
		store:    st,
		waCtrl:   waCtrl,
		mcpSvc:   mcpSvc,
		mux:      http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.hostGuard(s.mux)
}

// hostGuard blocks DNS-rebinding requests whose Host header is not loopback/localhost.
func (s *Server) hostGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(strings.TrimSpace(r.Host))
		if host != "" && !isLoopbackHost(host) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isLoopbackHost(host string) bool {
	if strings.HasPrefix(host, "[::1]") {
		return true
	}
	h := host
	if idx := strings.LastIndex(host, ":"); idx != -1 {
		h = host[:idx]
	}
	return h == "127.0.0.1" || h == "localhost" || h == "::1"
}

func (s *Server) routes() {
	// Streamable HTTP MCP endpoint (authenticated per-agent Bearer token).
	s.mux.Handle("/mcp", s.mcpSvc.HTTPHandler())

	// Minimal health check (returns no personal data).
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		snap := s.waCtrl.Status()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        true,
			"service":   "waconnect",
			"version":   config.AppVersion,
			"state":     snap.State,
			"paired":    snap.Paired,
			"connected": snap.Connected,
		})
	})

	// Admin-authenticated CLI control APIs.
	s.mux.HandleFunc("/api/status", s.requireAdmin(s.handleStatus))
	s.mux.HandleFunc("/api/pair/restart", s.requireAdmin(s.handlePairRestart))
	s.mux.HandleFunc("/api/pair/phone", s.requireAdmin(s.handlePairPhone))
	s.mux.HandleFunc("/api/session/reset", s.requireAdmin(s.handleSessionReset))

	s.mux.HandleFunc("/api/agents", s.requireAdmin(s.handleAgents))
	s.mux.HandleFunc("/api/agents/", s.requireAdmin(s.handleAgentByID))

	s.mux.HandleFunc("/api/chats", s.requireAdmin(s.handleChats))
	s.mux.HandleFunc("/api/chats/block", s.requireAdmin(s.handleChatBlock))

	s.mux.HandleFunc("/api/audit", s.requireAdmin(s.handleAudit))
}

func (s *Server) isAdminRequest(r *http.Request) bool {
	hdr := strings.TrimSpace(r.Header.Get("X-Admin-Key"))
	if hdr == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(hdr), []byte(s.adminKey)) == 1
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.isAdminRequest(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "admin authentication required"})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	stats, _ := s.store.GetStats(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"version":   config.AppVersion,
		"bind_addr": s.cfg.BindAddr,
		"mcp_url":   s.cfg.BaseURL() + "/mcp",
		"whatsapp":  s.waCtrl.Status(),
		"stats":     stats,
	})
}

func (s *Server) handlePairRestart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "POST required"})
		return
	}
	if err := s.waCtrl.RestartPairing(r.Context()); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "whatsapp": s.waCtrl.Status()})
}

func (s *Server) handlePairPhone(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "POST required"})
		return
	}
	var req struct {
		Phone string `json:"phone"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}
	code, err := s.waCtrl.PairWithPhone(r.Context(), req.Phone)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pairing_code": code, "whatsapp": s.waCtrl.Status()})
}

func (s *Server) handleSessionReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "POST required"})
		return
	}
	var req struct {
		RestartQR *bool `json:"restart_qr,omitempty"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	restartQR := true
	if req.RestartQR != nil {
		restartQR = *req.RestartQR
	}
	if err := s.waCtrl.ResetSession(r.Context(), restartQR); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "whatsapp": s.waCtrl.Status()})
}

func (s *Server) handleAgents(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		agents, err := s.store.ListAgents(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"agents": agents})

	case http.MethodPost:
		var req struct {
			Name      string `json:"name"`
			AgentType string `json:"agent_type"`
			Mode      string `json:"mode"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		ag, rawToken, err := s.store.CreateOrRotateAgent(r.Context(), req.Name, req.AgentType, req.Mode)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"agent":   ag,
			"token":   rawToken,
			"mcp_url": s.cfg.BaseURL() + "/mcp",
		})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
	}
}

func (s *Server) handleAgentByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/agents/")
	id = strings.TrimSpace(strings.TrimSuffix(id, "/"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "agent id required"})
		return
	}

	switch r.Method {
	case http.MethodPatch:
		var patch store.AgentPolicyPatch
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		ag, err := s.store.UpdateAgentPolicy(r.Context(), id, patch)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"agent": ag})

	case http.MethodDelete:
		if err := s.store.RevokeAgent(r.Context(), id); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
	}
}

func (s *Server) handleChats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "GET required"})
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 80
	}
	chats, err := s.store.ListChats(r.Context(), store.ListChatsFilter{
		Query:          r.URL.Query().Get("q"),
		IncludeBlocked: true,
		Limit:          limit,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"chats": chats})
}

func (s *Server) handleChatBlock(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "POST required"})
		return
	}
	var req struct {
		ChatJID string `json:"chat_jid"`
		Blocked bool   `json:"blocked"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}
	if err := s.store.SetChatBlocked(r.Context(), req.ChatJID, req.Blocked); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "GET required"})
		return
	}
	entries, err := s.store.ListAudit(r.Context(), 80)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
