package db

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// MessageReceipt records an individual recipient's delivery/read/played receipt on a message.
type MessageReceipt struct {
	ReaderJID  string `json:"reader_jid"`
	ReaderName string `json:"reader_name,omitempty"`
	Status     string `json:"status"` // "delivered", "read", "played"
	Timestamp  int64  `json:"timestamp"`
}

// UpsertMessageReceipts records per-member delivery/read/played receipts (monotonic by status rank)
// for a batch of message IDs from one reader, enabling group "who read my message?" queries.
func (d *DB) UpsertMessageReceipts(ctx context.Context, chatJID string, msgIDs []string, readerJID, readerName, status string, ts int64) error {
	rank := receiptRank(status)
	if rank == 0 || len(msgIDs) == 0 {
		return nil
	}
	resolvedChat := d.ResolveLID(strings.TrimSpace(chatJID))
	resolvedReader := d.ResolveLID(strings.TrimSpace(readerJID))
	if resolvedChat == "" || resolvedReader == "" {
		return nil
	}
	status = strings.ToLower(strings.TrimSpace(status))
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO message_receipts(chat_jid, msg_id, reader_jid, reader_name, status, timestamp)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, msg_id, reader_jid) DO UPDATE SET
			reader_name = CASE WHEN excluded.reader_name != '' AND excluded.reader_name NOT LIKE '%@%' THEN excluded.reader_name ELSE message_receipts.reader_name END,
			status = CASE WHEN (
				CASE message_receipts.status
					WHEN 'played' THEN 4
					WHEN 'read' THEN 3
					WHEN 'delivered' THEN 2
					WHEN 'sent' THEN 1
					ELSE 0
				END
			) < ? THEN excluded.status ELSE message_receipts.status END,
			timestamp = CASE WHEN excluded.timestamp > message_receipts.timestamp THEN excluded.timestamp ELSE message_receipts.timestamp END
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, id := range msgIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, err := stmt.ExecContext(ctx, resolvedChat, id, resolvedReader, readerName, status, ts, rank); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ReceiptsForMessages batch-fetches individual read/played/delivered receipts for a set of message IDs.
func (d *DB) ReceiptsForMessages(ctx context.Context, chatJID string, msgIDs []string) map[string][]MessageReceipt {
	if len(msgIDs) == 0 {
		return nil
	}
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	seen := make(map[string]bool, len(msgIDs))
	ph := make([]string, 0, minInt(len(msgIDs), 200))
	args := make([]any, 0, minInt(len(msgIDs), 200)+1)
	args = append(args, resolved)
	for _, id := range msgIDs {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ph = append(ph, "?")
		args = append(args, id)
		if len(ph) == 200 {
			break
		}
	}
	if len(ph) == 0 {
		return nil
	}
	rows, err := d.r.QueryContext(ctx, fmt.Sprintf(`
		SELECT msg_id, reader_jid, reader_name, status, timestamp
		FROM message_receipts
		WHERE chat_jid = ? AND msg_id IN (%s)
		ORDER BY timestamp ASC, reader_jid ASC
	`, strings.Join(ph, ",")), args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := make(map[string][]MessageReceipt)
	for rows.Next() {
		var msgID string
		var r MessageReceipt
		if rows.Scan(&msgID, &r.ReaderJID, &r.ReaderName, &r.Status, &r.Timestamp) == nil {
			if r.ReaderJID != "" && d.IsExplicitlyBlocked(r.ReaderJID) {
				continue
			}
			if name := d.ChatName(r.ReaderJID); name != "" && name != r.ReaderJID {
				r.ReaderName = name
			} else if r.ReaderName == "" {
				r.ReaderName = r.ReaderJID
			}
			out[msgID] = append(out[msgID], r)
		}
	}
	return out
}
