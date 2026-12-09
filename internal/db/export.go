package db

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type ExportOptions struct {
	ChatJIDs    []string // empty => export all non-blocked chats
	Format      string   // md, json, jsonl, csv, txt
	MsgType     string   // optional msg_type filter
	StarredOnly bool     // export starred messages only
	AfterTS     int64
	BeforeTS    int64
	OutputPath  string // explicit path (CLI) or generated inside OutputDir (MCP)
	OutputDir   string // safe base directory when OutputPath is empty
	Label       string // optional filename prefix when auto-generating path
}

type ExportResult struct {
	Path         string `json:"path"`
	Format       string `json:"format"`
	MessageCount int    `json:"message_count"`
	ChatCount    int    `json:"chat_count"`
	Bytes        int64  `json:"bytes"`
}

// Export streams synced messages straight from SQLite to disk (md, json, jsonl, csv, txt)
// with privacy firewall and OTP redaction enforced, avoiding LLM context bloat.
func (d *DB) Export(ctx context.Context, opt ExportOptions) (ExportResult, error) {
	format := strings.ToLower(strings.TrimSpace(opt.Format))
	if format == "" {
		format = "md"
	}
	switch format {
	case "md", "markdown":
		format = "md"
	case "json", "jsonl", "csv", "txt":
	default:
		return ExportResult{}, fmt.Errorf("unsupported export format %q (expected md, json, jsonl, csv, or txt)", opt.Format)
	}

	var conds []string
	var args []any
	if len(opt.ChatJIDs) > 0 {
		ph := make([]string, 0, len(opt.ChatJIDs))
		for _, j := range opt.ChatJIDs {
			res := d.ResolveLID(j)
			if d.IsBlocked(res) {
				return ExportResult{}, fmt.Errorf("chat %q is blocked by privacy firewall", j)
			}
			ph = append(ph, "?")
			args = append(args, res)
		}
		conds = append(conds, fmt.Sprintf("chat_jid IN (%s)", strings.Join(ph, ",")))
	}
	if opt.AfterTS > 0 {
		conds = append(conds, "timestamp >= ?")
		args = append(args, opt.AfterTS)
	}
	if opt.BeforeTS > 0 {
		conds = append(conds, "timestamp < ?")
		args = append(args, opt.BeforeTS)
	}
	if opt.StarredOnly {
		conds = append(conds, "starred = 1")
	}
	if mt := strings.ToLower(strings.TrimSpace(opt.MsgType)); mt != "" {
		if mt == "link" {
			conds = append(conds, "(body LIKE '%http://%' OR body LIKE '%https://%')")
		} else {
			conds = append(conds, "msg_type = ?")
			args = append(args, mt)
		}
	}

	query := `SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, transcript, reply_to_id, starred, receipt_status FROM messages`
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY timestamp ASC, id ASC"

	outPath := strings.TrimSpace(opt.OutputPath)
	if outPath == "" {
		dir := strings.TrimSpace(opt.OutputDir)
		if dir == "" {
			return ExportResult{}, fmt.Errorf("export output_dir or output_path is required")
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return ExportResult{}, err
		}
		slug := sanitizeFilename(opt.Label)
		if slug == "" {
			if len(opt.ChatJIDs) == 1 {
				slug = sanitizeFilename(firstNonEmptyStr(d.chatNameCached(d.ResolveLID(opt.ChatJIDs[0])), opt.ChatJIDs[0]))
			} else {
				slug = "whatsapp_archive"
			}
		}
		outPath = filepath.Join(dir, fmt.Sprintf("%s_%s.%s", slug, time.Now().Format("20060102_150405"), format))
	} else {
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			return ExportResult{}, err
		}
	}

	rows, err := d.r.QueryContext(ctx, query, args...)
	if err != nil {
		return ExportResult{}, err
	}
	defer rows.Close()

	f, err := os.CreateTemp(filepath.Dir(outPath), ".wac-export-*.tmp")
	if err != nil {
		return ExportResult{}, err
	}
	tmpPath := f.Name()
	_ = f.Chmod(0o600)
	committed := false
	defer func() {
		if !committed {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	bw := bufio.NewWriterSize(f, 64*1024)

	var csvW *csv.Writer
	if format == "csv" {
		csvW = csv.NewWriter(bw)
		_ = csvW.Write([]string{"timestamp", "time", "chat_jid", "chat_name", "message_id", "sender", "from_me", "type", "text", "caption", "filename", "reply_to_id", "starred", "receipt_status"})
	} else if format == "json" {
		_, _ = bw.WriteString("[\n")
	} else if format == "md" {
		title := opt.Label
		if title == "" {
			title = "WhatsApp Export"
		}
		_, _ = fmt.Fprintf(bw, "# %s\n\n_Exported %s_\n\n", title, time.Now().Format(time.RFC3339))
	}

	// Snapshot blocked/chat/contact lookup maps once before streaming rows to avoid
	// 2x RLock acquisitions per exported message row.
	d.mu.RLock()
	chatNames := make(map[string]string, len(d.chatsByJID))
	for jid, ch := range d.chatsByJID {
		chatNames[jid] = ch.Name
	}
	contactNames := make(map[string]string, len(d.contactsByJID))
	for jid, ct := range d.contactsByJID {
		if n := firstNonEmptyStr(ct.FullName, ct.BusinessName, ct.PushName); n != "" {
			contactNames[jid] = n
		}
	}
	blockedSnap := make(map[string]bool, len(d.blocked))
	for jid := range d.blocked {
		blockedSnap[jid] = true
	}
	d.mu.RUnlock()

	chatsSeen := make(map[string]bool)
	msgCount := 0
	lastChat := ""
	multiChat := len(opt.ChatJIDs) != 1

	for rows.Next() {
		var m Message
		var fromMe, starred int
		if err := rows.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
			&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename, &m.Transcript, &m.ReplyToID, &starred, &m.ReceiptStatus); err != nil {
			return ExportResult{}, err
		}
		if blockedSnap[m.ChatJID] {
			continue
		}
		m.FromMe = fromMe != 0
		m.Starred = starred != 0
		m.ChatName = chatNames[m.ChatJID]
		if m.FromMe {
			m.SenderName = "Me"
		} else if cn := contactNames[m.SenderJID]; cn != "" {
			m.SenderName = cn
		} else if m.ChatName != "" && !strings.HasSuffix(m.ChatJID, "@g.us") &&
			(m.SenderName == "" || m.SenderName == m.SenderJID || strings.Contains(m.SenderName, "@")) {
			m.SenderName = m.ChatName
		} else if m.SenderName == "" {
			m.SenderName = m.SenderJID
		}
		redactMessage(&m)
		sender := m.SenderName
		chatsSeen[m.ChatJID] = true

		switch format {
		case "csv":
			_ = csvW.Write([]string{
				strconv.FormatInt(m.Timestamp, 10), time.Unix(m.Timestamp, 0).Format(time.RFC3339),
				m.ChatJID, m.ChatName, m.ID, sender, strconv.FormatBool(m.FromMe),
				m.MsgType, m.Body, m.MediaCaption, m.MediaFilename, m.ReplyToID,
				strconv.FormatBool(m.Starred), m.ReceiptStatus,
			})
		case "jsonl":
			b, _ := json.Marshal(m)
			_, _ = bw.Write(b)
			_ = bw.WriteByte('\n')
		case "json":
			if msgCount > 0 {
				_, _ = bw.WriteString(",\n")
			}
			b, _ := json.Marshal(m)
			_, _ = bw.WriteString("  ")
			_, _ = bw.Write(b)
		case "txt":
			line := exportBodyText(m)
			if multiChat {
				_, _ = fmt.Fprintf(bw, "[%s] (%s) %s: %s\n", time.Unix(m.Timestamp, 0).Format("2006-01-02 15:04:05"), firstNonEmptyStr(m.ChatName, m.ChatJID), sender, line)
			} else {
				_, _ = fmt.Fprintf(bw, "[%s] %s: %s\n", time.Unix(m.Timestamp, 0).Format("2006-01-02 15:04:05"), sender, line)
			}
		case "md":
			if multiChat && m.ChatJID != lastChat {
				lastChat = m.ChatJID
				_, _ = fmt.Fprintf(bw, "\n## %s (%s)\n\n", firstNonEmptyStr(m.ChatName, m.ChatJID), m.ChatJID)
			}
			_, _ = fmt.Fprintf(bw, "- **%s** `%s`: %s\n", sender, time.Unix(m.Timestamp, 0).Format("2006-01-02 15:04"), exportBodyText(m))
		}
		msgCount++
	}
	if err := rows.Err(); err != nil {
		return ExportResult{}, err
	}

	if format == "csv" {
		csvW.Flush()
		if err := csvW.Error(); err != nil {
			return ExportResult{}, err
		}
	} else if format == "json" {
		if msgCount > 0 {
			_ = bw.WriteByte('\n')
		}
		_, _ = bw.WriteString("]\n")
	}
	if err := bw.Flush(); err != nil {
		return ExportResult{}, err
	}
	if err := f.Close(); err != nil {
		return ExportResult{}, err
	}
	if err := os.Rename(tmpPath, outPath); err != nil {
		return ExportResult{}, err
	}
	committed = true
	var sz int64
	if st, err := os.Stat(outPath); err == nil {
		sz = st.Size()
	}
	return ExportResult{
		Path:         outPath,
		Format:       format,
		MessageCount: msgCount,
		ChatCount:    len(chatsSeen),
		Bytes:        sz,
	}, nil
}

func exportBodyText(m Message) string {
	var parts []string
	if m.MsgType != "" && m.MsgType != "text" {
		if m.MsgType == "document" && m.MediaFilename != "" {
			parts = append(parts, "[document: "+m.MediaFilename+"]")
		} else if m.Body == "" {
			parts = append(parts, "["+m.MsgType+"]")
		}
	}
	if s := strings.TrimSpace(m.Body); s != "" {
		parts = append(parts, strings.ReplaceAll(s, "\n", " "))
	}
	if s := strings.TrimSpace(m.MediaCaption); s != "" {
		parts = append(parts, strings.ReplaceAll(s, "\n", " "))
	}
	if s := strings.TrimSpace(m.Transcript); s != "" {
		parts = append(parts, strings.ReplaceAll(s, "\n", " "))
	}
	if len(parts) == 0 {
		return "[empty]"
	}
	res := strings.Join(parts, " ")
	if m.Starred {
		res += " ★"
	}
	if m.FromMe && m.ReceiptStatus != "" && m.ReceiptStatus != "sent" {
		res += " [" + m.ReceiptStatus + "]"
	}
	return res
}

func sanitizeFilename(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
		case r == ' ' || r == '-' || r == '_':
			if b.Len() > 0 && b.String()[b.Len()-1] != '_' {
				b.WriteByte('_')
			}
		}
		if b.Len() >= 40 {
			break
		}
	}
	return strings.Trim(b.String(), "_")
}
