package db

import "context"

// PruneOldMessages deletes (or dry-run counts) messages older than cutoffUnix (with timestamp > 0)
// along with their matching message_receipts and reactions (and FTS5 rows via triggers), while
// leaving chats, contacts, lid_map, blocked_chats, allowed_chats, and firewall_settings untouched.
func (d *DB) PruneOldMessages(ctx context.Context, cutoffUnix int64, dryRun bool) (int64, error) {
	if cutoffUnix <= 0 {
		return 0, nil
	}
	if dryRun {
		var count int64
		if err := d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE timestamp > 0 AND timestamp < ?`, cutoffUnix).Scan(&count); err != nil {
			return 0, err
		}
		return count, nil
	}

	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM message_receipts
		WHERE EXISTS (
			SELECT 1 FROM messages m
			WHERE m.chat_jid = message_receipts.chat_jid
			  AND m.id = message_receipts.msg_id
			  AND m.timestamp > 0 AND m.timestamp < ?
		)
	`, cutoffUnix); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM reactions
		WHERE EXISTS (
			SELECT 1 FROM messages m
			WHERE m.chat_jid = reactions.chat_jid
			  AND m.id = reactions.target_msg_id
			  AND m.timestamp > 0 AND m.timestamp < ?
		)
	`, cutoffUnix); err != nil {
		return 0, err
	}

	res, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE timestamp > 0 AND timestamp < ?`, cutoffUnix)
	if err != nil {
		return 0, err
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}

	var newCounts map[string]int
	var newTotal int64
	if deleted > 0 {
		newCounts = make(map[string]int)
		rows, qErr := tx.QueryContext(ctx, `SELECT chat_jid, COUNT(*) FROM messages GROUP BY chat_jid`)
		if qErr != nil {
			return 0, qErr
		}
		for rows.Next() {
			var cj string
			var cnt int
			if rows.Scan(&cj, &cnt) == nil && cj != "" {
				newCounts[cj] = cnt
				newTotal += int64(cnt)
			}
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return 0, rErr
		}
		_ = rows.Close()
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}

	if deleted > 0 {
		d.mu.Lock()
		d.msgCounts = newCounts
		d.totalMsgs.Store(newTotal)
		d.mu.Unlock()
		_, _ = d.w.ExecContext(ctx, `PRAGMA incremental_vacuum;`)
	}
	return deleted, nil
}
