package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	AgentModeReadOnly = "read_only"
	AgentModeReadSend = "read_send"
)

// Agent represents a connected AI client with its own scoped Bearer token and policy rules.
type Agent struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	AgentType       string   `json:"agent_type"`
	TokenPrefix     string   `json:"token_prefix"`
	Mode            string   `json:"mode"`
	Allowlist       []string `json:"allowlist"`
	Blocklist       []string `json:"blocklist"`
	RedactOTP       bool     `json:"redact_otp"`
	MaxSendsPerHour int      `json:"max_sends_per_hour"`
	CreatedAt       int64    `json:"created_at"`
	LastSeenAt      int64    `json:"last_seen_at"`
	RevokedAt       int64    `json:"revoked_at"`
}

func ValidAgentMode(mode string) bool {
	return mode == AgentModeReadOnly || mode == AgentModeReadSend
}

func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func generateRawToken() (string, string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", "", err
	}
	raw := "wac_" + hex.EncodeToString(b)
	return raw, raw[:12], nil
}

func generateID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

// CreateOrRotateAgent creates a named agent (or rotates the token of an existing agent of the same name)
// and returns the Agent record along with the plaintext Bearer token (shown once).
func (s *Store) CreateOrRotateAgent(ctx context.Context, name, agentType, mode string) (*Agent, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, "", fmt.Errorf("agent name is required")
	}
	if agentType == "" {
		agentType = "generic"
	}
	if !ValidAgentMode(mode) {
		mode = AgentModeReadSend
	}

	rawToken, prefix, err := generateRawToken()
	if err != nil {
		return nil, "", err
	}
	hash := HashToken(rawToken)
	now := time.Now().Unix()

	// Check if agent name already exists.
	var existingID string
	err = s.db.QueryRowContext(ctx, `SELECT id FROM agents WHERE name = ?`, name).Scan(&existingID)
	if err == nil && existingID != "" {
		_, err = s.db.ExecContext(ctx, `
			UPDATE agents SET agent_type = ?, mode = ?, token_hash = ?, token_prefix = ?, revoked_at = 0
			WHERE id = ?
		`, agentType, mode, hash, prefix, existingID)
		if err != nil {
			return nil, "", err
		}
		ag, err := s.GetAgentByID(ctx, existingID)
		return ag, rawToken, err
	}

	id := generateID("ag")
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO agents(id, name, agent_type, token_hash, token_prefix, mode, allowlist_json, blocklist_json, redact_otp, max_sends_per_hour, created_at)
		VALUES(?, ?, ?, ?, ?, ?, '[]', '[]', 1, 15, ?)
	`, id, name, agentType, hash, prefix, mode, now)
	if err != nil {
		return nil, "", err
	}
	ag, err := s.GetAgentByID(ctx, id)
	return ag, rawToken, err
}

func (s *Store) AuthenticateAgent(ctx context.Context, rawToken string) (*Agent, error) {
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" {
		return nil, nil
	}
	hash := HashToken(rawToken)
	ag, err := s.scanAgent(s.db.QueryRowContext(ctx, `
		SELECT id, name, agent_type, token_prefix, mode, allowlist_json, blocklist_json, redact_otp, max_sends_per_hour, created_at, last_seen_at, revoked_at
		FROM agents WHERE token_hash = ? AND revoked_at = 0
	`, hash))
	if err != nil || ag == nil {
		return nil, err
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE agents SET last_seen_at = ? WHERE id = ?`, time.Now().Unix(), ag.ID)
	return ag, nil
}

func (s *Store) GetAgentByID(ctx context.Context, id string) (*Agent, error) {
	return s.scanAgent(s.db.QueryRowContext(ctx, `
		SELECT id, name, agent_type, token_prefix, mode, allowlist_json, blocklist_json, redact_otp, max_sends_per_hour, created_at, last_seen_at, revoked_at
		FROM agents WHERE id = ?
	`, id))
}

func (s *Store) ListAgents(ctx context.Context) ([]Agent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, agent_type, token_prefix, mode, allowlist_json, blocklist_json, redact_otp, max_sends_per_hour, created_at, last_seen_at, revoked_at
		FROM agents WHERE revoked_at = 0 ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		ag, err := scanAgentRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *ag)
	}
	return out, rows.Err()
}

type AgentPolicyPatch struct {
	Mode            *string   `json:"mode,omitempty"`
	Allowlist       *[]string `json:"allowlist,omitempty"`
	Blocklist       *[]string `json:"blocklist,omitempty"`
	RedactOTP       *bool     `json:"redact_otp,omitempty"`
	MaxSendsPerHour *int      `json:"max_sends_per_hour,omitempty"`
}

func (s *Store) UpdateAgentPolicy(ctx context.Context, id string, patch AgentPolicyPatch) (*Agent, error) {
	ag, err := s.GetAgentByID(ctx, id)
	if err != nil || ag == nil {
		return nil, fmt.Errorf("agent not found")
	}
	if patch.Mode != nil {
		if !ValidAgentMode(*patch.Mode) {
			return nil, fmt.Errorf("invalid mode %q", *patch.Mode)
		}
		ag.Mode = *patch.Mode
	}
	if patch.Allowlist != nil {
		ag.Allowlist = *patch.Allowlist
	}
	if patch.Blocklist != nil {
		ag.Blocklist = *patch.Blocklist
	}
	if patch.RedactOTP != nil {
		ag.RedactOTP = *patch.RedactOTP
	}
	if patch.MaxSendsPerHour != nil && *patch.MaxSendsPerHour >= 0 {
		ag.MaxSendsPerHour = *patch.MaxSendsPerHour
	}

	allowB, _ := json.Marshal(ag.Allowlist)
	blockB, _ := json.Marshal(ag.Blocklist)
	_, err = s.db.ExecContext(ctx, `
		UPDATE agents SET mode = ?, allowlist_json = ?, blocklist_json = ?, redact_otp = ?, max_sends_per_hour = ?
		WHERE id = ?
	`, ag.Mode, string(allowB), string(blockB), boolInt(ag.RedactOTP), ag.MaxSendsPerHour, ag.ID)
	if err != nil {
		return nil, err
	}
	return s.GetAgentByID(ctx, ag.ID)
}

func (s *Store) RevokeAgent(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET revoked_at = ? WHERE id = ?`, time.Now().Unix(), id)
	return err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *Store) scanAgent(row *sql.Row) (*Agent, error) {
	ag, err := scanAgentRow(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return ag, err
}

func scanAgentRow(r rowScanner) (*Agent, error) {
	var ag Agent
	var allowJSON, blockJSON string
	var redactInt int
	if err := r.Scan(&ag.ID, &ag.Name, &ag.AgentType, &ag.TokenPrefix, &ag.Mode, &allowJSON, &blockJSON,
		&redactInt, &ag.MaxSendsPerHour, &ag.CreatedAt, &ag.LastSeenAt, &ag.RevokedAt); err != nil {
		return nil, err
	}
	ag.RedactOTP = redactInt != 0
	_ = json.Unmarshal([]byte(allowJSON), &ag.Allowlist)
	_ = json.Unmarshal([]byte(blockJSON), &ag.Blocklist)
	if ag.Allowlist == nil {
		ag.Allowlist = []string{}
	}
	if ag.Blocklist == nil {
		ag.Blocklist = []string{}
	}
	return &ag, nil
}
