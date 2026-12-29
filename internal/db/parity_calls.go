package db

import (
	"context"
	"database/sql"
	"sort"
	"strings"
	"time"
)

// EventResponse stores a single participant's RSVP to a WhatsApp Event message.
type EventResponse struct {
	ChatJID    string `json:"chat_jid"`
	EventMsgID string `json:"event_msg_id"`
	SenderJID  string `json:"sender_jid"`
	SenderName string `json:"sender_name,omitempty"`
	Response   string `json:"response"` // going | not_going | maybe
	Timestamp  int64  `json:"timestamp"`
}

// EventTally summarizes RSVP counts and responder names for one response bucket.
type EventTally struct {
	Response string   `json:"response"`
	Count    int      `json:"count"`
	Senders  []string `json:"senders,omitempty"`
}

// CallRecording tracks a native voice/video call and its recorded audio/video/muxed artifacts.
type CallRecording struct {
	CallID      string `json:"call_id"`
	ChatJID     string `json:"chat_jid"`
	ChatName    string `json:"chat_name,omitempty"`
	Direction   string `json:"direction"`  // outbound | inbound
	MediaType   string `json:"media_type"` // voice | video
	StartedAt   int64  `json:"started_at"`
	EndedAt     int64  `json:"ended_at,omitempty"`
	DurationSec int    `json:"duration_sec,omitempty"`
	AudioPath   string `json:"audio_path,omitempty"`
	VideoPath   string `json:"video_path,omitempty"`
	MuxedPath   string `json:"muxed_path,omitempty"`
	Transcript  string `json:"transcript,omitempty"`
	Status      string `json:"status"` // ringing | active | recording | ended | failed | rejected
}

// SetMessagePinned records the Unix expiry timestamp of an in-chat pinned message (0 to unpin).
func (d *DB) SetMessagePinned(ctx context.Context, chatJID, msgID string, pinnedUntil int64) error {
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	msgID = strings.TrimSpace(msgID)
	if resolved == "" || msgID == "" {
		return nil
	}
	if pinnedUntil < 0 {
		pinnedUntil = 0
	}
	_, err := d.w.ExecContext(ctx, `UPDATE messages SET pinned_until = ? WHERE chat_jid = ? AND id = ?`, pinnedUntil, resolved, msgID)
	return err
}

// SetMessageKept marks or unmarks a disappearing message as kept in chat.
func (d *DB) SetMessageKept(ctx context.Context, chatJID, msgID string, kept bool) error {
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	msgID = strings.TrimSpace(msgID)
	if resolved == "" || msgID == "" {
		return nil
	}
	_, err := d.w.ExecContext(ctx, `UPDATE messages SET kept = ? WHERE chat_jid = ? AND id = ?`, boolInt(kept), resolved, msgID)
	return err
}

// UpdateMessageMediaDirectPath refreshes a message's CDN direct_path after a MediaRetry response.
func (d *DB) UpdateMessageMediaDirectPath(ctx context.Context, chatJID, msgID, directPath string) error {
	resolved := d.ResolveLID(strings.TrimSpace(chatJID))
	msgID = strings.TrimSpace(msgID)
	directPath = strings.TrimSpace(directPath)
	if resolved == "" || msgID == "" || directPath == "" {
		return nil
	}
	if resolved == "status@broadcast" {
		_, err := d.w.ExecContext(ctx, `UPDATE statuses SET media_direct_path = ? WHERE id = ?`, directPath, msgID)
		return err
	}
	_, err := d.w.ExecContext(ctx, `UPDATE messages SET media_direct_path = ? WHERE chat_jid = ? AND id = ?`, directPath, resolved, msgID)
	return err
}

// UpsertEventResponse persists a participant's latest RSVP (going / not_going / maybe) for a WhatsApp Event.
func (d *DB) UpsertEventResponse(ctx context.Context, r EventResponse) error {
	chatJID := d.ResolveLID(strings.TrimSpace(r.ChatJID))
	eventID := strings.TrimSpace(r.EventMsgID)
	senderJID := d.ResolveLID(strings.TrimSpace(r.SenderJID))
	resp := strings.ToLower(strings.TrimSpace(r.Response))
	if chatJID == "" || eventID == "" || senderJID == "" || resp == "" {
		return nil
	}
	ts := r.Timestamp
	if ts <= 0 {
		ts = time.Now().Unix()
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO event_responses(chat_jid, event_msg_id, sender_jid, sender_name, response, timestamp)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_jid, event_msg_id, sender_jid) DO UPDATE SET
			sender_name = CASE WHEN excluded.sender_name != '' AND excluded.sender_name NOT LIKE '%@%' THEN excluded.sender_name ELSE event_responses.sender_name END,
			response = excluded.response,
			timestamp = CASE WHEN excluded.timestamp >= event_responses.timestamp THEN excluded.timestamp ELSE event_responses.timestamp END
	`, chatJID, eventID, senderJID, strings.TrimSpace(r.SenderName), resp, ts)
	return err
}

// EventTallies batch-loads RSVP summaries for a set of event message IDs in one chat.
func (d *DB) EventTallies(ctx context.Context, chatJID string, eventMsgIDs []string) map[string][]EventTally {
	if len(eventMsgIDs) == 0 {
		return nil
	}
	resolved := d.ResolveLID(chatJID)
	seen := make(map[string]bool, len(eventMsgIDs))
	ph := make([]string, 0, minInt(len(eventMsgIDs), 100))
	args := make([]any, 0, minInt(len(eventMsgIDs), 100)+1)
	args = append(args, resolved)
	for _, id := range eventMsgIDs {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ph = append(ph, "?")
		args = append(args, id)
		if len(ph) == 100 {
			break
		}
	}
	if len(ph) == 0 {
		return nil
	}
	rows, err := d.r.QueryContext(ctx, `
		SELECT event_msg_id, sender_jid, sender_name, response
		FROM event_responses
		WHERE chat_jid = ? AND event_msg_id IN (`+strings.Join(ph, ",")+`) AND response != ''
		ORDER BY timestamp ASC, sender_jid ASC
	`, args...)
	if err != nil {
		return nil
	}
	defer rows.Close()

	byEvent := make(map[string]map[string][]string)
	for rows.Next() {
		var eid, sjid, sname, resp string
		if rows.Scan(&eid, &sjid, &sname, &resp) != nil || resp == "" {
			continue
		}
		if sjid != "" && d.IsExplicitlyBlocked(sjid) {
			continue
		}
		if byEvent[eid] == nil {
			byEvent[eid] = make(map[string][]string)
		}
		byEvent[eid][resp] = append(byEvent[eid][resp], d.resolveVoterName(sjid, sname))
	}
	if len(byEvent) == 0 {
		return nil
	}
	order := []string{"going", "maybe", "not_going"}
	out := make(map[string][]EventTally, len(byEvent))
	for eid, buckets := range byEvent {
		var tallies []EventTally
		for _, k := range order {
			if senders := buckets[k]; len(senders) > 0 {
				tallies = append(tallies, EventTally{Response: k, Count: len(senders), Senders: senders})
			}
		}
		for k, senders := range buckets {
			if k != "going" && k != "maybe" && k != "not_going" && len(senders) > 0 {
				tallies = append(tallies, EventTally{Response: k, Count: len(senders), Senders: senders})
			}
		}
		if len(tallies) > 0 {
			out[eid] = tallies
		}
	}
	return out
}

// ListContacts returns synced contacts filtered by optional query and privacy firewall, sorted by display name.
func (d *DB) ListContacts(_ context.Context, query string, limit int) []Contact {
	d.maybeSyncFirewall()
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	qLower := foldAccents(strings.TrimSpace(query))
	qDigits := stripNonDigits(query)

	d.mu.RLock()
	out := make([]Contact, 0, minInt(len(d.contactsByJID), limit))
	for jid, ct := range d.contactsByJID {
		canon := canonicalJIDKey(jid)
		resolved := d.resolveLIDLocked(canon)
		if d.blocked[jid] || d.blocked[canon] || d.blocked[resolved] || (ct.LID != "" && (d.blocked[ct.LID] || d.blocked[canonicalJIDKey(ct.LID)])) {
			continue
		}
		if d.fwMode == FirewallModeAllowlist {
			allowed := d.allowed[jid] || d.allowed[canon] || d.allowed[resolved] || (ct.LID != "" && (d.allowed[ct.LID] || d.allowed[canonicalJIDKey(ct.LID)]))
			if !allowed {
				continue
			}
		}
		if qLower != "" {
			matched := strings.Contains(foldAccents(ct.FullName), qLower) ||
				strings.Contains(foldAccents(ct.PushName), qLower) ||
				strings.Contains(foldAccents(ct.BusinessName), qLower) ||
				strings.Contains(strings.ToLower(ct.JID), qLower) ||
				(qDigits != "" && strings.Contains(ct.Phone, qDigits))
			if !matched {
				continue
			}
		}
		out = append(out, ct)
	}
	d.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		di, dj := strings.ToLower(out[i].DisplayName()), strings.ToLower(out[j].DisplayName())
		if di != dj {
			return di < dj
		}
		return out[i].JID < out[j].JID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// DeleteContactLocal removes a contact record from local SQLite and in-memory caches.
func (d *DB) DeleteContactLocal(ctx context.Context, jid string) error {
	resolved := d.ResolveLID(strings.TrimSpace(jid))
	if resolved == "" {
		return nil
	}
	if _, err := d.w.ExecContext(ctx, `DELETE FROM contacts WHERE jid = ?`, resolved); err != nil {
		return err
	}
	d.mu.Lock()
	delete(d.contactsByJID, resolved)
	d.rebuildDirIndexLocked()
	d.mu.Unlock()
	return nil
}

// UpsertCallRecording inserts or updates a voice/video call recording record in SQLite.
func (d *DB) UpsertCallRecording(ctx context.Context, rec CallRecording) error {
	rec.CallID = strings.TrimSpace(rec.CallID)
	if rec.CallID == "" {
		return nil
	}
	rec.ChatJID = d.ResolveLID(strings.TrimSpace(rec.ChatJID))
	if rec.ChatName == "" && rec.ChatJID != "" {
		rec.ChatName = d.ChatName(rec.ChatJID)
	}
	if rec.StartedAt <= 0 {
		rec.StartedAt = time.Now().Unix()
	}
	if rec.MediaType == "" {
		rec.MediaType = "voice"
	}
	if rec.Status == "" {
		rec.Status = "active"
	}
	_, err := d.w.ExecContext(ctx, `
		INSERT INTO call_recordings(call_id, chat_jid, chat_name, direction, media_type, started_at, ended_at, duration_sec, audio_path, video_path, muxed_path, transcript, status)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(call_id) DO UPDATE SET
			chat_jid = CASE WHEN excluded.chat_jid != '' THEN excluded.chat_jid ELSE call_recordings.chat_jid END,
			chat_name = CASE WHEN excluded.chat_name != '' THEN excluded.chat_name ELSE call_recordings.chat_name END,
			direction = CASE WHEN excluded.direction != '' THEN excluded.direction ELSE call_recordings.direction END,
			media_type = CASE WHEN excluded.media_type != '' THEN excluded.media_type ELSE call_recordings.media_type END,
			ended_at = CASE WHEN excluded.ended_at > 0 THEN excluded.ended_at ELSE call_recordings.ended_at END,
			duration_sec = CASE WHEN excluded.duration_sec > 0 THEN excluded.duration_sec ELSE call_recordings.duration_sec END,
			audio_path = CASE WHEN excluded.audio_path != '' THEN excluded.audio_path ELSE call_recordings.audio_path END,
			video_path = CASE WHEN excluded.video_path != '' THEN excluded.video_path ELSE call_recordings.video_path END,
			muxed_path = CASE WHEN excluded.muxed_path != '' THEN excluded.muxed_path ELSE call_recordings.muxed_path END,
			transcript = CASE WHEN excluded.transcript != '' THEN excluded.transcript ELSE call_recordings.transcript END,
			status = CASE WHEN call_recordings.status IN ('ended', 'rejected') THEN call_recordings.status WHEN excluded.status != '' THEN excluded.status ELSE call_recordings.status END
	`, rec.CallID, rec.ChatJID, rec.ChatName, rec.Direction, rec.MediaType, rec.StartedAt, rec.EndedAt,
		rec.DurationSec, rec.AudioPath, rec.VideoPath, rec.MuxedPath, rec.Transcript, rec.Status)
	return err
}

// GetCallRecording fetches one call recording by ID, hiding firewall-blocked peers.
func (d *DB) GetCallRecording(ctx context.Context, callID string) (*CallRecording, error) {
	row := d.r.QueryRowContext(ctx, `
		SELECT call_id, chat_jid, chat_name, direction, media_type, started_at, ended_at, duration_sec, audio_path, video_path, muxed_path, transcript, status
		FROM call_recordings WHERE call_id = ? LIMIT 1
	`, strings.TrimSpace(callID))
	var r CallRecording
	if err := row.Scan(&r.CallID, &r.ChatJID, &r.ChatName, &r.Direction, &r.MediaType, &r.StartedAt, &r.EndedAt,
		&r.DurationSec, &r.AudioPath, &r.VideoPath, &r.MuxedPath, &r.Transcript, &r.Status); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if r.ChatJID != "" && d.IsBlocked(r.ChatJID) {
		return nil, nil
	}
	if r.ChatJID == "" && d.FirewallMode() == FirewallModeAllowlist {
		return nil, nil
	}
	if r.ChatName == "" && r.ChatJID != "" {
		r.ChatName = d.ChatName(r.ChatJID)
	}
	r.Transcript = RedactOTP(r.Transcript)
	return &r, nil
}

// ListCallRecordings returns recent call recordings, filtered by optional chatJID and privacy firewall.
func (d *DB) ListCallRecordings(ctx context.Context, chatJID string, limit int) ([]CallRecording, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	isAllowlist := d.FirewallMode() == FirewallModeAllowlist
	var rows *sql.Rows
	var err error
	if cj := strings.TrimSpace(chatJID); cj != "" {
		resolved := d.ResolveLID(cj)
		if d.IsBlocked(resolved) {
			return []CallRecording{}, nil
		}
		rows, err = d.r.QueryContext(ctx, `
			SELECT call_id, chat_jid, chat_name, direction, media_type, started_at, ended_at, duration_sec, audio_path, video_path, muxed_path, transcript, status
			FROM call_recordings WHERE chat_jid = ? ORDER BY started_at DESC LIMIT ?
		`, resolved, limit)
	} else {
		allowClause := ""
		if isAllowlist {
			allowClause = ` AND (chat_jid IN (SELECT jid FROM allowed_chats) OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = call_recordings.chat_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))`
		}
		rows, err = d.r.QueryContext(ctx, `
			SELECT call_id, chat_jid, chat_name, direction, media_type, started_at, ended_at, duration_sec, audio_path, video_path, muxed_path, transcript, status
			FROM call_recordings
			WHERE chat_jid NOT IN (SELECT jid FROM blocked_chats)
			  AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = call_recordings.chat_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))`+allowClause+`
			ORDER BY started_at DESC LIMIT ?
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]CallRecording, 0, limit)
	for rows.Next() {
		var r CallRecording
		if rows.Scan(&r.CallID, &r.ChatJID, &r.ChatName, &r.Direction, &r.MediaType, &r.StartedAt, &r.EndedAt,
			&r.DurationSec, &r.AudioPath, &r.VideoPath, &r.MuxedPath, &r.Transcript, &r.Status) != nil {
			continue
		}
		if (r.ChatJID != "" && d.IsBlocked(r.ChatJID)) || (r.ChatJID == "" && isAllowlist) {
			continue
		}
		if r.ChatName == "" && r.ChatJID != "" {
			r.ChatName = d.ChatName(r.ChatJID)
		}
		r.Transcript = RedactOTP(r.Transcript)
		out = append(out, r)
		if len(out) >= limit {
			break
		}
	}
	return out, rows.Err()
}

// UpdateCallRecordingTranscript stores a local transcript for a recorded call.
func (d *DB) UpdateCallRecordingTranscript(ctx context.Context, callID, transcript string) error {
	_, err := d.w.ExecContext(ctx, `UPDATE call_recordings SET transcript = ? WHERE call_id = ?`, strings.TrimSpace(transcript), strings.TrimSpace(callID))
	return err
}

// DeleteCallRecording removes a call recording row (e.g. rolling back a failed call answer).
func (d *DB) DeleteCallRecording(ctx context.Context, callID string) error {
	_, err := d.w.ExecContext(ctx, `DELETE FROM call_recordings WHERE call_id = ?`, strings.TrimSpace(callID))
	return err
}
