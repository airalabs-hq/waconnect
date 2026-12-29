package db

import (
	"context"
	"database/sql"
	"strings"
	"time"
)

type lidMergePair struct {
	lid string
	pn  string
}

func isMergeableLIDPair(lid, pn string) bool {
	return lid != "" && pn != "" && lid != pn &&
		strings.HasSuffix(lid, "@lid") &&
		strings.HasSuffix(pn, "@s.whatsapp.net")
}

// MergeMappedLIDs repairs any historical chats, messages, contacts, reactions, polls,
// labels, or firewall entries that were saved under an @lid before its phone mapping arrived.
// On a clean database with no unmerged @lid rows this returns immediately with zero writes.
func (d *DB) MergeMappedLIDs(ctx context.Context) error {
	rows, err := d.w.QueryContext(ctx, `
		SELECT lm.lid, lm.phone_jid
		FROM lid_map lm
		WHERE lm.lid LIKE '%@lid'
		  AND lm.phone_jid LIKE '%@s.whatsapp.net'
		  AND (
			EXISTS(SELECT 1 FROM chats c WHERE c.jid = lm.lid)
			OR EXISTS(SELECT 1 FROM messages m WHERE m.chat_jid = lm.lid OR m.sender_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM contacts ct WHERE ct.jid = lm.lid)
			OR EXISTS(SELECT 1 FROM reactions r WHERE r.chat_jid = lm.lid OR r.sender_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM polls p WHERE p.chat_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM poll_votes pv WHERE pv.chat_jid = lm.lid OR pv.voter_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM label_associations la WHERE la.chat_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM event_responses er WHERE er.chat_jid = lm.lid OR er.sender_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM message_receipts mr WHERE mr.chat_jid = lm.lid OR mr.reader_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM blocked_chats bc WHERE bc.jid = lm.lid)
			OR EXISTS(SELECT 1 FROM allowed_chats ac WHERE ac.jid = lm.lid)
			OR EXISTS(SELECT 1 FROM scheduled_messages sm WHERE sm.chat_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM auto_reply_rules ar WHERE ar.chat_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM call_recordings cr WHERE cr.chat_jid = lm.lid)
			OR EXISTS(SELECT 1 FROM statuses st WHERE st.sender_jid = lm.lid)
		  )
	`)
	if err != nil {
		return err
	}
	var pairs []lidMergePair
	for rows.Next() {
		var lid, pn string
		if rows.Scan(&lid, &pn) == nil && isMergeableLIDPair(lid, pn) {
			pairs = append(pairs, lidMergePair{lid: lid, pn: pn})
		}
	}
	_ = rows.Close()
	if len(pairs) == 0 {
		return nil
	}

	tx, err := d.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().Unix()
	for _, p := range pairs {
		if _, err := mergeLIDIntoPNTx(ctx, tx, p.lid, p.pn, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// mergeLIDIntoPNTx consolidates any rows stored under lidJID into the canonical pnJID
// within an existing SQLite write transaction.
func mergeLIDIntoPNTx(ctx context.Context, tx *sql.Tx, lidJID, pnJID string, now int64) (bool, error) {
	if !isMergeableLIDPair(lidJID, pnJID) {
		return false, nil
	}

	// Quick existence check so already-clean mappings do zero write work.
	var exists int
	err := tx.QueryRowContext(ctx, `
		SELECT 1 WHERE
			EXISTS(SELECT 1 FROM chats WHERE jid = ?1)
			OR EXISTS(SELECT 1 FROM messages WHERE chat_jid = ?1 OR sender_jid = ?1)
			OR EXISTS(SELECT 1 FROM contacts WHERE jid = ?1)
			OR EXISTS(SELECT 1 FROM reactions WHERE chat_jid = ?1 OR sender_jid = ?1)
			OR EXISTS(SELECT 1 FROM polls WHERE chat_jid = ?1)
			OR EXISTS(SELECT 1 FROM poll_votes WHERE chat_jid = ?1 OR voter_jid = ?1)
			OR EXISTS(SELECT 1 FROM label_associations WHERE chat_jid = ?1)
			OR EXISTS(SELECT 1 FROM event_responses WHERE chat_jid = ?1 OR sender_jid = ?1)
			OR EXISTS(SELECT 1 FROM message_receipts WHERE chat_jid = ?1 OR reader_jid = ?1)
			OR EXISTS(SELECT 1 FROM blocked_chats WHERE jid = ?1)
			OR EXISTS(SELECT 1 FROM allowed_chats WHERE jid = ?1)
			OR EXISTS(SELECT 1 FROM scheduled_messages WHERE chat_jid = ?1)
			OR EXISTS(SELECT 1 FROM auto_reply_rules WHERE chat_jid = ?1)
			OR EXISTS(SELECT 1 FROM call_recordings WHERE chat_jid = ?1)
			OR EXISTS(SELECT 1 FROM statuses WHERE sender_jid = ?1)
	`, lidJID).Scan(&exists)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	// 1. Privacy firewall propagation: if the @lid chat was blocked or allowlisted, propagate to pnJID
	// and delete the superseded @lid row so subsequent unblock/disallow never leaves zombie entries.
	var lidBlocked int
	_ = tx.QueryRowContext(ctx, `
		SELECT 1 WHERE EXISTS(SELECT 1 FROM blocked_chats WHERE jid = ?)
		            OR EXISTS(SELECT 1 FROM chats WHERE jid = ? AND blocked = 1)
	`, lidJID, lidJID).Scan(&lidBlocked)
	if lidBlocked == 1 {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO blocked_chats(jid, blocked_at) VALUES(?, ?)`, pnJID, now); err != nil {
			return false, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM blocked_chats WHERE jid = ?`, lidJID); err != nil {
		return false, err
	}
	var lidAllowed int
	_ = tx.QueryRowContext(ctx, `SELECT 1 FROM allowed_chats WHERE jid = ? LIMIT 1`, lidJID).Scan(&lidAllowed)
	if lidAllowed == 1 {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO allowed_chats(jid, allowed_at) VALUES(?, ?)`, pnJID, now); err != nil {
			return false, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM allowed_chats WHERE jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 2. Merge chats row.
	if err := mergeChatRowTx(ctx, tx, lidJID, pnJID, lidBlocked == 1, now); err != nil {
		return false, err
	}

	// 3. Merge messages (chat_jid + sender_jid). INSERT OR IGNORE + DELETE triggers FTS5 cleanly.
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO messages(
			chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body,
			media_caption, media_mime, media_filename, media_direct_path, media_key,
			media_enc_sha256, media_sha256, media_file_length, transcript, reply_to_id,
			reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept
		)
		SELECT
			?, id, CASE WHEN sender_jid = ? THEN ? ELSE sender_jid END, sender_name, from_me, timestamp, msg_type, body,
			media_caption, media_mime, media_filename, media_direct_path, media_key,
			media_enc_sha256, media_sha256, media_file_length, transcript, reply_to_id,
			reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept
		FROM messages WHERE chat_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE messages
		SET sender_jid = ?,
		    sender_name = CASE WHEN sender_name = ? THEN ? ELSE sender_name END
		WHERE sender_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}

	// 4. Merge contacts row.
	if err := mergeContactRowTx(ctx, tx, lidJID, pnJID, now); err != nil {
		return false, err
	}

	// 5. Merge reactions (chat_jid and sender_jid).
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO reactions(chat_jid, target_msg_id, sender_jid, sender_name, emoji, timestamp)
		SELECT ?, target_msg_id, CASE WHEN sender_jid = ? THEN ? ELSE sender_jid END, sender_name, emoji, timestamp
		FROM reactions WHERE chat_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM reactions WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO reactions(chat_jid, target_msg_id, sender_jid, sender_name, emoji, timestamp)
		SELECT chat_jid, target_msg_id, ?, sender_name, emoji, timestamp
		FROM reactions WHERE sender_jid = ?
	`, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM reactions WHERE sender_jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 6. Merge polls & poll_votes.
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO polls(chat_jid, msg_id, question, options_json, max_choices, creator_jid)
		SELECT ?, msg_id, question, options_json, max_choices, CASE WHEN creator_jid = ? THEN ? ELSE creator_jid END
		FROM polls WHERE chat_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM polls WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE polls SET creator_jid = ? WHERE creator_jid = ?`, pnJID, lidJID); err != nil {
		return false, err
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO poll_votes(chat_jid, poll_msg_id, voter_jid, voter_name, selected_json, updated_at)
		SELECT ?, poll_msg_id, CASE WHEN voter_jid = ? THEN ? ELSE voter_jid END, voter_name, selected_json, updated_at
		FROM poll_votes WHERE chat_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM poll_votes WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO poll_votes(chat_jid, poll_msg_id, voter_jid, voter_name, selected_json, updated_at)
		SELECT chat_jid, poll_msg_id, ?, voter_name, selected_json, updated_at
		FROM poll_votes WHERE voter_jid = ?
	`, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM poll_votes WHERE voter_jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 7. Merge label_associations.
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO label_associations(label_id, chat_jid, msg_id, updated_at)
		SELECT label_id, ?, msg_id, updated_at
		FROM label_associations WHERE chat_jid = ?
	`, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM label_associations WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 8. Merge event_responses.
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO event_responses(chat_jid, event_msg_id, sender_jid, sender_name, response, timestamp)
		SELECT ?, event_msg_id, CASE WHEN sender_jid = ? THEN ? ELSE sender_jid END, sender_name, response, timestamp
		FROM event_responses WHERE chat_jid = ?
	`, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM event_responses WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO event_responses(chat_jid, event_msg_id, sender_jid, sender_name, response, timestamp)
		SELECT chat_jid, event_msg_id, ?, sender_name, response, timestamp
		FROM event_responses WHERE sender_jid = ?
	`, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM event_responses WHERE sender_jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 8b. Merge message_receipts monotonically (preserving highest status rank & max timestamp).
	const receiptConflictSQL = `
		ON CONFLICT(chat_jid, msg_id, reader_jid) DO UPDATE SET
			reader_name = CASE WHEN excluded.reader_name != '' AND excluded.reader_name NOT LIKE '%@%' AND (message_receipts.reader_name = '' OR message_receipts.reader_name LIKE '%@%') THEN excluded.reader_name ELSE message_receipts.reader_name END,
			status = CASE WHEN (
				CASE excluded.status
					WHEN 'played' THEN 4
					WHEN 'read' THEN 3
					WHEN 'delivered' THEN 2
					WHEN 'sent' THEN 1
					ELSE 0
				END
			) > (
				CASE message_receipts.status
					WHEN 'played' THEN 4
					WHEN 'read' THEN 3
					WHEN 'delivered' THEN 2
					WHEN 'sent' THEN 1
					ELSE 0
				END
			) THEN excluded.status ELSE message_receipts.status END,
			timestamp = CASE WHEN excluded.timestamp > message_receipts.timestamp THEN excluded.timestamp ELSE message_receipts.timestamp END
	`
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO message_receipts(chat_jid, msg_id, reader_jid, reader_name, status, timestamp)
		SELECT ?, msg_id, CASE WHEN reader_jid = ? THEN ? ELSE reader_jid END, reader_name, status, timestamp
		FROM message_receipts WHERE chat_jid = ?
	`+receiptConflictSQL, pnJID, lidJID, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM message_receipts WHERE chat_jid = ?`, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO message_receipts(chat_jid, msg_id, reader_jid, reader_name, status, timestamp)
		SELECT chat_jid, msg_id, ?, reader_name, status, timestamp
		FROM message_receipts WHERE reader_jid = ?
	`+receiptConflictSQL, pnJID, lidJID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM message_receipts WHERE reader_jid = ?`, lidJID); err != nil {
		return false, err
	}

	// 9. Re-point auxiliary tables.
	for _, q := range []string{
		`UPDATE scheduled_messages SET chat_jid = ? WHERE chat_jid = ?`,
		`UPDATE auto_reply_rules SET chat_jid = ? WHERE chat_jid = ?`,
		`UPDATE call_recordings SET chat_jid = ? WHERE chat_jid = ?`,
		`UPDATE statuses SET sender_jid = ? WHERE sender_jid = ?`,
	} {
		if _, err := tx.ExecContext(ctx, q, pnJID, lidJID); err != nil {
			return false, err
		}
	}

	return true, nil
}

func mergeChatRowTx(ctx context.Context, tx *sql.Tx, lidJID, pnJID string, forceBlocked bool, now int64) error {
	var lidChat Chat
	var lGroup, lBiz, lArch, lPin, lBlk, lFromMe int
	var lEph int64
	err := tx.QueryRowContext(ctx, `
		SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration
		FROM chats WHERE jid = ?
	`, lidJID).Scan(
		&lidChat.JID, &lidChat.Name, &lidChat.Phone, &lidChat.LID,
		&lGroup, &lBiz, &lidChat.UnreadCount, &lArch, &lPin,
		&lidChat.MutedUntil, &lBlk, &lidChat.LastMessageAt, &lidChat.LastMessageText, &lFromMe, &lEph,
	)
	if err == sql.ErrNoRows {
		// Still ensure pnJID chat records lid and blocked status if it already exists.
		if forceBlocked {
			_, _ = tx.ExecContext(ctx, `UPDATE chats SET lid = CASE WHEN lid = '' THEN ? ELSE lid END, blocked = 1, updated_at = ? WHERE jid = ?`, lidJID, now, pnJID)
		} else {
			_, _ = tx.ExecContext(ctx, `UPDATE chats SET lid = CASE WHEN lid = '' THEN ? ELSE lid END, updated_at = ? WHERE jid = ?`, lidJID, now, pnJID)
		}
		return nil
	}
	if err != nil {
		return err
	}
	lidChat.IsGroup, lidChat.IsBusiness, lidChat.Archived, lidChat.Pinned, lidChat.Blocked, lidChat.LastMessageFromMe =
		lGroup != 0, lBiz != 0, lArch != 0, lPin != 0, lBlk != 0 || forceBlocked, lFromMe != 0
	if lEph > 0 {
		lidChat.EphemeralExpiration = uint32(lEph)
	}

	var pnChat Chat
	var pGroup, pBiz, pArch, pPin, pBlk, pFromMe int
	var pEph int64
	pErr := tx.QueryRowContext(ctx, `
		SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration
		FROM chats WHERE jid = ?
	`, pnJID).Scan(
		&pnChat.JID, &pnChat.Name, &pnChat.Phone, &pnChat.LID,
		&pGroup, &pBiz, &pnChat.UnreadCount, &pArch, &pPin,
		&pnChat.MutedUntil, &pBlk, &pnChat.LastMessageAt, &pnChat.LastMessageText, &pFromMe, &pEph,
	)
	if pErr != nil && pErr != sql.ErrNoRows {
		return pErr
	}

	merged := lidChat
	merged.JID = pnJID
	if merged.Phone == "" {
		merged.Phone = phoneFromJID(pnJID)
	}
	merged.LID = lidJID
	if merged.Name == lidJID || strings.HasSuffix(merged.Name, "@lid") {
		merged.Name = ""
	}

	if pErr == nil {
		pnChat.IsGroup, pnChat.IsBusiness, pnChat.Archived, pnChat.Pinned, pnChat.Blocked, pnChat.LastMessageFromMe =
			pGroup != 0, pBiz != 0, pArch != 0, pPin != 0, pBlk != 0 || forceBlocked, pFromMe != 0
		if pEph > 0 {
			pnChat.EphemeralExpiration = uint32(pEph)
		}

		merged = pnChat
		if merged.Phone == "" {
			merged.Phone = phoneFromJID(pnJID)
		}
		if merged.LID == "" {
			merged.LID = lidJID
		}
		if (merged.Name == "" || merged.Name == pnJID || merged.Name == merged.Phone || merged.Name == "+"+merged.Phone) &&
			lidChat.Name != "" && lidChat.Name != lidJID && !strings.HasSuffix(lidChat.Name, "@lid") {
			merged.Name = lidChat.Name
		}
		merged.IsGroup = merged.IsGroup || lidChat.IsGroup
		merged.IsBusiness = merged.IsBusiness || lidChat.IsBusiness
		merged.Pinned = merged.Pinned || lidChat.Pinned
		merged.Blocked = merged.Blocked || lidChat.Blocked
		if merged.MutedUntil == -1 || lidChat.MutedUntil == -1 {
			merged.MutedUntil = -1
		} else if lidChat.MutedUntil > merged.MutedUntil {
			merged.MutedUntil = lidChat.MutedUntil
		}
		if merged.EphemeralExpiration == 0 {
			merged.EphemeralExpiration = lidChat.EphemeralExpiration
		}
		if lidChat.UnreadCount > 0 {
			merged.UnreadCount += lidChat.UnreadCount
		}
		if lidChat.LastMessageAt > merged.LastMessageAt || (lidChat.LastMessageAt == merged.LastMessageAt && merged.LastMessageText == "" && lidChat.LastMessageText != "") {
			merged.LastMessageAt = lidChat.LastMessageAt
			merged.LastMessageText = lidChat.LastMessageText
			merged.LastMessageFromMe = lidChat.LastMessageFromMe
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chats(jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			name = excluded.name,
			phone = excluded.phone,
			lid = excluded.lid,
			is_group = excluded.is_group,
			is_business = excluded.is_business,
			unread_count = excluded.unread_count,
			archived = excluded.archived,
			pinned = excluded.pinned,
			muted_until = excluded.muted_until,
			blocked = excluded.blocked,
			last_message_at = excluded.last_message_at,
			last_message_preview = excluded.last_message_preview,
			last_message_from_me = excluded.last_message_from_me,
			ephemeral_expiration = excluded.ephemeral_expiration,
			updated_at = excluded.updated_at
	`, merged.JID, merged.Name, merged.Phone, merged.LID, boolInt(merged.IsGroup), boolInt(merged.IsBusiness),
		merged.UnreadCount, boolInt(merged.Archived), boolInt(merged.Pinned), merged.MutedUntil,
		boolInt(merged.Blocked), merged.LastMessageAt, merged.LastMessageText, boolInt(merged.LastMessageFromMe), int64(merged.EphemeralExpiration), now); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM chats WHERE jid = ?`, lidJID)
	return err
}

func mergeContactRowTx(ctx context.Context, tx *sql.Tx, lidJID, pnJID string, now int64) error {
	var lidCt Contact
	err := tx.QueryRowContext(ctx, `
		SELECT jid, phone, lid, full_name, push_name, business_name
		FROM contacts WHERE jid = ?
	`, lidJID).Scan(&lidCt.JID, &lidCt.Phone, &lidCt.LID, &lidCt.FullName, &lidCt.PushName, &lidCt.BusinessName)
	if err == sql.ErrNoRows {
		_, _ = tx.ExecContext(ctx, `UPDATE contacts SET lid = CASE WHEN lid = '' THEN ? ELSE lid END, updated_at = ? WHERE jid = ?`, lidJID, now, pnJID)
		return nil
	}
	if err != nil {
		return err
	}
	phone := lidCt.Phone
	if phone == "" {
		phone = phoneFromJID(pnJID)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO contacts(jid, phone, lid, full_name, push_name, business_name, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			phone = CASE WHEN contacts.phone != '' THEN contacts.phone ELSE excluded.phone END,
			lid = CASE WHEN contacts.lid != '' THEN contacts.lid ELSE excluded.lid END,
			full_name = CASE WHEN contacts.full_name != '' THEN contacts.full_name ELSE excluded.full_name END,
			push_name = CASE WHEN contacts.push_name != '' THEN contacts.push_name ELSE excluded.push_name END,
			business_name = CASE WHEN contacts.business_name != '' THEN contacts.business_name ELSE excluded.business_name END,
			updated_at = excluded.updated_at
	`, pnJID, phone, lidJID, lidCt.FullName, lidCt.PushName, lidCt.BusinessName, now); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM contacts WHERE jid = ?`, lidJID)
	return err
}

// syncMergedLIDsCacheLocked refreshes in-memory chat/contact/count/firewall caches for
// any @lid -> @s.whatsapp.net pairs that merged during UpsertBatch.
func (d *DB) syncMergedLIDsCache(ctx context.Context, pairs []lidMergePair) {
	if len(pairs) == 0 {
		return
	}
	type refreshed struct {
		lid         string
		pn          string
		chat        *Chat
		contact     *Contact
		msgCount    int
		hasRx       bool
		isBlockedPN bool
		isAllowedPN bool
	}
	updates := make([]refreshed, 0, len(pairs))
	for _, p := range pairs {
		u := refreshed{lid: p.lid, pn: p.pn}
		var ch Chat
		var isGroup, isBiz, arch, pin, blk, fromMe int
		var eph int64
		if d.r.QueryRowContext(ctx, `
			SELECT jid, name, phone, lid, is_group, is_business, unread_count, archived, pinned, muted_until, blocked, last_message_at, last_message_preview, last_message_from_me, ephemeral_expiration
			FROM chats WHERE jid = ?
		`, p.pn).Scan(&ch.JID, &ch.Name, &ch.Phone, &ch.LID, &isGroup, &isBiz, &ch.UnreadCount, &arch, &pin, &ch.MutedUntil, &blk, &ch.LastMessageAt, &ch.LastMessageText, &fromMe, &eph) == nil {
			ch.IsGroup, ch.IsBusiness, ch.Archived, ch.Pinned, ch.Blocked, ch.LastMessageFromMe =
				isGroup != 0, isBiz != 0, arch != 0, pin != 0, blk != 0, fromMe != 0
			if eph > 0 {
				ch.EphemeralExpiration = uint32(eph)
			}
			u.chat = &ch
		}
		var ct Contact
		if d.r.QueryRowContext(ctx, `
			SELECT jid, phone, lid, full_name, push_name, business_name
			FROM contacts WHERE jid = ?
		`, p.pn).Scan(&ct.JID, &ct.Phone, &ct.LID, &ct.FullName, &ct.PushName, &ct.BusinessName) == nil {
			u.contact = &ct
		}
		_ = d.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE chat_jid = ?`, p.pn).Scan(&u.msgCount)
		var rxOne int
		if d.r.QueryRowContext(ctx, `SELECT 1 FROM reactions WHERE chat_jid = ? LIMIT 1`, p.pn).Scan(&rxOne) == nil && rxOne == 1 {
			u.hasRx = true
		}
		var blkOne int
		if d.r.QueryRowContext(ctx, `SELECT 1 FROM blocked_chats WHERE jid = ? LIMIT 1`, p.pn).Scan(&blkOne) == nil && blkOne == 1 {
			u.isBlockedPN = true
		}
		var allowOne int
		if d.r.QueryRowContext(ctx, `SELECT 1 FROM allowed_chats WHERE jid = ? LIMIT 1`, p.pn).Scan(&allowOne) == nil && allowOne == 1 {
			u.isAllowedPN = true
		}
		updates = append(updates, u)
	}

	d.mu.Lock()
	for _, u := range updates {
		delete(d.chatsByJID, u.lid)
		delete(d.contactsByJID, u.lid)
		delete(d.chatsWithReactions, u.lid)
		delete(d.blocked, u.lid)
		delete(d.blocked, canonicalJIDKey(u.lid))
		delete(d.allowed, u.lid)
		delete(d.allowed, canonicalJIDKey(u.lid))

		prevLID := d.msgCounts[u.lid]
		delete(d.msgCounts, u.lid)
		prevPN := d.msgCounts[u.pn]
		if u.msgCount > 0 {
			d.msgCounts[u.pn] = u.msgCount
		} else {
			delete(d.msgCounts, u.pn)
		}
		d.totalMsgs.Add(int64(u.msgCount - prevPN - prevLID))

		if u.isBlockedPN {
			d.blocked[canonicalJIDKey(u.pn)] = true
		}
		if u.isAllowedPN {
			d.allowed[canonicalJIDKey(u.pn)] = true
		}
		if u.chat != nil {
			u.chat.Blocked = u.chat.Blocked || d.blocked[canonicalJIDKey(u.pn)]
			d.chatsByJID[u.pn] = *u.chat
		}
		if u.contact != nil {
			d.contactsByJID[u.pn] = *u.contact
		}
		if u.hasRx {
			d.chatsWithReactions[u.pn] = true
		}
	}
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
}
