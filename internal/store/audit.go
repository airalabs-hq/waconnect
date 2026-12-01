package store

import (
	"context"
	"time"
)

type AuditEntry struct {
	ID        int64  `json:"id"`
	AgentID   string `json:"agent_id"`
	AgentName string `json:"agent_name"`
	Tool      string `json:"tool"`
	ChatJID   string `json:"chat_jid,omitempty"`
	Summary   string `json:"summary"`
	Allowed   bool   `json:"allowed"`
	CreatedAt int64  `json:"created_at"`
}

func (s *Store) LogAudit(ctx context.Context, e AuditEntry) {
	if e.CreatedAt == 0 {
		e.CreatedAt = time.Now().Unix()
	}
	_, _ = s.db.ExecContext(ctx, `
		INSERT INTO audit_log(agent_id, agent_name, tool, chat_jid, summary, allowed, created_at)
		VALUES(?, ?, ?, ?, ?, ?, ?)
	`, e.AgentID, e.AgentName, e.Tool, e.ChatJID, e.Summary, boolInt(e.Allowed), e.CreatedAt)
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]AuditEntry, error) {
	if limit <= 0 || limit > 200 {
		limit = 60
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, agent_id, agent_name, tool, chat_jid, summary, allowed, created_at
		FROM audit_log ORDER BY id DESC LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		var allowed int
		if err := rows.Scan(&e.ID, &e.AgentID, &e.AgentName, &e.Tool, &e.ChatJID, &e.Summary, &allowed, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.Allowed = allowed != 0
		out = append(out, e)
	}
	return out, rows.Err()
}
