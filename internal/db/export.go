package db

import (
	"archive/zip"
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	defaultZipMaxMediaFiles = 250
	hardZipMaxMediaFiles    = 1000
	defaultZipMaxMediaBytes = 250 << 20 // 250 MiB total bundled media
	hardZipMaxMediaBytes    = 512 << 20 // 512 MiB absolute cap
	maxZipSingleMediaBytes  = 64 << 20  // 64 MiB per attachment
)

type ExportOptions struct {
	ChatJIDs      []string // empty => export all non-blocked chats
	Format        string   // md, json, jsonl, csv, txt, whatsapp, zip
	MsgType       string   // optional msg_type filter
	StarredOnly   bool     // export starred messages only
	AfterTS       int64
	BeforeTS      int64
	OutputPath    string // explicit path (CLI) or generated inside OutputDir (MCP)
	OutputDir     string // safe base directory when OutputPath is empty
	Label         string // optional filename prefix when auto-generating path
	OwnName       string // optional display name for FromMe messages in whatsapp/zip formats (default "You")
	MaxMediaFiles int    // optional cap on bundled media files in zip mode (default 250, max 1000)
	MaxMediaBytes int64  // optional cap on bundled media bytes in zip mode (default 250 MiB, max 512 MiB)
	// MediaResolver resolves or downloads a local regular file for media messages in zip mode.
	MediaResolver func(ctx context.Context, m Message) (localPath string, err error)
}

type ExportResult struct {
	Path         string `json:"path"`
	Format       string `json:"format"`
	MessageCount int    `json:"message_count"`
	ChatCount    int    `json:"chat_count"`
	Bytes        int64  `json:"bytes"`
	MediaCount   int    `json:"media_count,omitempty"`
	MediaOmitted int    `json:"media_omitted,omitempty"`
}

// Export streams synced messages straight from SQLite to disk (md, json, jsonl, csv, txt,
// whatsapp native .txt, or zip with _chat.txt + attached media) with privacy firewall and
// OTP redaction enforced, avoiding LLM context bloat.
func (d *DB) Export(ctx context.Context, opt ExportOptions) (ExportResult, error) {
	format := strings.ToLower(strings.TrimSpace(opt.Format))
	if format == "" {
		format = "md"
	}
	fileExt := format
	switch format {
	case "md", "markdown":
		format, fileExt = "md", "md"
	case "json", "jsonl", "csv", "txt":
		fileExt = format
	case "whatsapp", "wa", "whatsapp_txt":
		format, fileExt = "whatsapp", "txt"
	case "zip", "whatsapp_zip", "wa_zip":
		format, fileExt = "zip", "zip"
	default:
		return ExportResult{}, fmt.Errorf("unsupported export format %q (expected md, json, jsonl, csv, txt, whatsapp, or zip)", opt.Format)
	}

	d.SyncExternalFirewall(ctx)

	var conds []string
	var args []any
	if len(opt.ChatJIDs) > 0 {
		ph := make([]string, 0, len(opt.ChatJIDs))
		for _, j := range opt.ChatJIDs {
			res := d.ResolveLID(j)
			if d.IsBlocked(j) || d.IsBlocked(res) {
				return ExportResult{}, fmt.Errorf("chat %q is blocked by privacy firewall", j)
			}
			ph = append(ph, "?")
			args = append(args, res)
		}
		conds = append(conds, fmt.Sprintf("chat_jid IN (%s)", strings.Join(ph, ",")))
	} else {
		conds = append(conds,
			"chat_jid NOT IN (SELECT jid FROM blocked_chats)",
			"NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.chat_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))",
		)
		if d.FirewallMode() == FirewallModeAllowlist {
			conds = append(conds, "(chat_jid IN (SELECT jid FROM allowed_chats) OR EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.chat_jid AND lm.phone_jid IN (SELECT jid FROM allowed_chats)))")
		}
	}
	conds = append(conds,
		"(from_me = 1 OR (sender_jid NOT IN (SELECT jid FROM blocked_chats) AND NOT EXISTS (SELECT 1 FROM lid_map lm WHERE lm.lid = messages.sender_jid AND lm.phone_jid IN (SELECT jid FROM blocked_chats))))",
	)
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

	query := `SELECT chat_jid, id, sender_jid, sender_name, from_me, timestamp, msg_type, body, media_caption, media_mime, media_filename, media_direct_path, media_key, media_enc_sha256, media_sha256, media_file_length, transcript, reply_to_id, reply_sender, reply_preview, edited, original_body, starred, receipt_status, pinned_until, kept FROM messages`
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
		tsPart := time.Now().Format("20060102_150405")
		if format == "whatsapp" || format == "zip" {
			if len(opt.ChatJIDs) == 1 {
				outPath = filepath.Join(dir, fmt.Sprintf("WhatsApp_Chat_with_%s_%s.%s", slug, tsPart, fileExt))
			} else if strings.TrimSpace(opt.Label) != "" {
				outPath = filepath.Join(dir, fmt.Sprintf("WhatsApp_%s_%s.%s", slug, tsPart, fileExt))
			} else {
				outPath = filepath.Join(dir, fmt.Sprintf("WhatsApp_Chats_%s.%s", tsPart, fileExt))
			}
		} else {
			outPath = filepath.Join(dir, fmt.Sprintf("%s_%s.%s", slug, tsPart, fileExt))
		}
		outPath = uniqueExportPath(outPath)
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

	var bw *bufio.Writer
	var zw *zip.Writer
	var chatTmpFile *os.File
	var chatTmpPath string
	var chatBW *bufio.Writer
	if format == "zip" {
		zw = zip.NewWriter(f)
		chatTmpFile, err = os.CreateTemp(filepath.Dir(outPath), ".wac-chat-*.tmp")
		if err != nil {
			return ExportResult{}, err
		}
		chatTmpPath = chatTmpFile.Name()
		_ = chatTmpFile.Chmod(0o600)
		defer func() {
			if chatTmpFile != nil {
				_ = chatTmpFile.Close()
			}
			if chatTmpPath != "" {
				_ = os.Remove(chatTmpPath)
			}
		}()
		chatBW = bufio.NewWriterSize(chatTmpFile, 64*1024)
	} else {
		bw = bufio.NewWriterSize(f, 64*1024)
	}

	var csvW *csv.Writer
	if format == "csv" {
		csvW = csv.NewWriter(bw)
		_ = csvW.Write([]string{"timestamp", "time", "chat_jid", "chat_name", "message_id", "sender", "from_me", "type", "text", "caption", "filename", "reply_to_id", "starred", "receipt_status", "edited", "original_body", "reply_sender", "reply_preview"})
	} else if format == "json" {
		_, _ = bw.WriteString("[\n")
	} else if format == "md" {
		title := opt.Label
		if title == "" {
			title = "WhatsApp Export"
		}
		_, _ = fmt.Fprintf(bw, "# %s\n\n_Exported %s_\n\n", title, time.Now().Format(time.RFC3339))
	}

	// Snapshot blocked/LID/chat/contact lookup maps once before streaming rows to avoid
	// repeated RLock acquisitions per exported message row.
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
		blockedSnap[canonicalJIDKey(jid)] = true
	}
	lidSnap := make(map[string]string, len(d.lids))
	for lid, phone := range d.lids {
		lidSnap[lid] = phone
		lidSnap[canonicalJIDKey(lid)] = canonicalJIDKey(phone)
	}
	d.mu.RUnlock()

	maxMediaFiles := opt.MaxMediaFiles
	if maxMediaFiles <= 0 {
		maxMediaFiles = defaultZipMaxMediaFiles
	} else if maxMediaFiles > hardZipMaxMediaFiles {
		maxMediaFiles = hardZipMaxMediaFiles
	}
	maxMediaBytes := opt.MaxMediaBytes
	if maxMediaBytes <= 0 {
		maxMediaBytes = defaultZipMaxMediaBytes
	} else if maxMediaBytes > hardZipMaxMediaBytes {
		maxMediaBytes = hardZipMaxMediaBytes
	}

	ownDisplayName := sanitizeWhatsAppSender(opt.OwnName)
	if ownDisplayName == "" {
		ownDisplayName = "You"
	}

	chatsSeen := make(map[string]bool)
	msgCount := 0
	mediaCount := 0
	mediaOmitted := 0
	var mediaBytes int64
	lastChat := ""
	multiChat := len(opt.ChatJIDs) != 1

	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return ExportResult{}, err
		}
		var m Message
		var fromMe, edited, starred, kept int
		var mediaLen int64
		if err := rows.Scan(&m.ChatJID, &m.ID, &m.SenderJID, &m.SenderName, &fromMe, &m.Timestamp,
			&m.MsgType, &m.Body, &m.MediaCaption, &m.MediaMime, &m.MediaFilename,
			&m.MediaDirectPath, &m.MediaKey, &m.MediaEncSHA256, &m.MediaSHA256, &mediaLen,
			&m.Transcript, &m.ReplyToID, &m.ReplySender, &m.ReplyPreview, &edited, &m.OriginalBody, &starred, &m.ReceiptStatus, &m.PinnedUntil, &kept); err != nil {
			return ExportResult{}, err
		}
		m.FromMe = fromMe != 0
		m.Edited = edited != 0
		chatCanon := canonicalJIDKey(m.ChatJID)
		if blockedSnap[m.ChatJID] || blockedSnap[chatCanon] {
			continue
		}
		if mapped, ok := lidSnap[chatCanon]; ok && blockedSnap[mapped] {
			continue
		}
		if !m.FromMe && m.SenderJID != "" {
			senderCanon := canonicalJIDKey(m.SenderJID)
			if blockedSnap[m.SenderJID] || blockedSnap[senderCanon] {
				continue
			}
			if mapped, ok := lidSnap[senderCanon]; ok && blockedSnap[mapped] {
				continue
			}
		}
		if mediaLen > 0 {
			m.MediaFileLength = uint64(mediaLen)
		}
		m.Starred = starred != 0
		m.Kept = kept != 0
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
				strconv.FormatBool(m.Edited), m.OriginalBody, m.ReplySender, m.ReplyPreview,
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
		case "whatsapp":
			waSender := formatWhatsAppSender(m, ownDisplayName)
			waBody := formatWhatsAppBody(m, "")
			writeWhatsAppLine(bw, m, waSender, waBody, multiChat)
		case "zip":
			attachedName := ""
			if isExportMediaMessage(m) {
				if opt.MediaResolver != nil && mediaCount < maxMediaFiles && mediaBytes < maxMediaBytes {
					if localPath, rErr := opt.MediaResolver(ctx, m); rErr == nil && strings.TrimSpace(localPath) != "" {
						entryName, written, fatalErr := addMediaToZip(zw, localPath, m, mediaCount+1, maxMediaBytes-mediaBytes)
						if fatalErr != nil {
							return ExportResult{}, fatalErr
						}
						if entryName != "" {
							attachedName = entryName
							mediaCount++
							mediaBytes += written
						} else {
							mediaOmitted++
						}
					} else {
						mediaOmitted++
					}
				} else {
					mediaOmitted++
				}
			}
			waSender := formatWhatsAppSender(m, ownDisplayName)
			waBody := formatWhatsAppBody(m, attachedName)
			writeWhatsAppLine(chatBW, m, waSender, waBody, multiChat)
		}
		msgCount++
	}
	if err := rows.Err(); err != nil {
		return ExportResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return ExportResult{}, err
	}

	if format == "zip" {
		if err := chatBW.Flush(); err != nil {
			return ExportResult{}, err
		}
		if _, err := chatTmpFile.Seek(0, io.SeekStart); err != nil {
			return ExportResult{}, err
		}
		hdr := &zip.FileHeader{
			Name:     "_chat.txt",
			Method:   zip.Deflate,
			Modified: time.Now(),
		}
		hdr.SetMode(0o600)
		entryW, err := zw.CreateHeader(hdr)
		if err != nil {
			return ExportResult{}, err
		}
		if _, err := io.Copy(entryW, chatTmpFile); err != nil {
			return ExportResult{}, err
		}
		if err := zw.Close(); err != nil {
			return ExportResult{}, err
		}
	} else {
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
		MediaCount:   mediaCount,
		MediaOmitted: mediaOmitted,
	}, nil
}

func writeWhatsAppLine(bw *bufio.Writer, m Message, sender, body string, multiChat bool) {
	tsStr := time.Unix(m.Timestamp, 0).Local().Format("02/01/2006, 15:04")
	if multiChat {
		chatLabel := sanitizeWhatsAppSender(firstNonEmptyStr(m.ChatName, formatWhatsAppFallbackJID(m.ChatJID)))
		_, _ = fmt.Fprintf(bw, "%s - [%s] %s: %s\n", tsStr, chatLabel, sender, body)
		return
	}
	_, _ = fmt.Fprintf(bw, "%s - %s: %s\n", tsStr, sender, body)
}

func formatWhatsAppSender(m Message, ownDisplayName string) string {
	if m.FromMe {
		return ownDisplayName
	}
	name := strings.TrimSpace(m.SenderName)
	if name == "" || strings.Contains(name, "@") {
		name = formatWhatsAppFallbackJID(firstNonEmptyStr(m.SenderJID, m.ChatJID))
	}
	clean := sanitizeWhatsAppSender(name)
	if clean == "" {
		return "Unknown"
	}
	return clean
}

func formatWhatsAppFallbackJID(jid string) string {
	jid = strings.TrimSpace(jid)
	if at := strings.IndexByte(jid, '@'); at > 0 {
		user := jid[:at]
		if colon := strings.IndexByte(user, ':'); colon > 0 {
			user = user[:colon]
		}
		if isDigitsOnly(user) && strings.HasSuffix(jid, "@s.whatsapp.net") {
			return "+" + user
		}
		return user
	}
	return jid
}

func isDigitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func sanitizeWhatsAppSender(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	return strings.TrimSpace(s)
}

func normalizeExportMultiline(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return strings.TrimSpace(s)
}

func isExportMediaMessage(m Message) bool {
	switch m.MsgType {
	case "image", "video", "audio", "voice_note", "document", "sticker":
		return true
	case "template":
		return m.MediaDirectPath != "" || m.MediaMime != "" || m.MediaFilename != ""
	default:
		return false
	}
}

func isPlaceholderBody(body, msgType string) bool {
	low := strings.ToLower(strings.TrimSpace(body))
	if low == "" {
		return true
	}
	if msgType != "" && low == "["+strings.ToLower(msgType)+"]" {
		return true
	}
	switch low {
	case "[image]", "[video]", "[audio]", "[voice_note]", "[document]", "[sticker]", "[media]":
		return true
	}
	return false
}

func formatWhatsAppBody(m Message, attachedName string) string {
	if m.MsgType == "deleted" {
		if m.FromMe {
			return "You deleted this message"
		}
		return "This message was deleted"
	}
	if isExportMediaMessage(m) {
		head := "<Media omitted>"
		if attachedName != "" {
			head = "<attached: " + attachedName + ">"
		}
		var lines []string
		lines = append(lines, head)
		caption := normalizeExportMultiline(m.MediaCaption)
		if caption != "" {
			lines = append(lines, caption)
		}
		body := normalizeExportMultiline(m.Body)
		if body != "" && !isPlaceholderBody(body, m.MsgType) && body != caption {
			lines = append(lines, body)
		}
		if tr := normalizeExportMultiline(m.Transcript); tr != "" && tr != caption && tr != body {
			lines = append(lines, tr)
		}
		return strings.Join(lines, "\n")
	}

	var lines []string
	body := normalizeExportMultiline(m.Body)
	if body != "" {
		lines = append(lines, body)
	}
	if capText := normalizeExportMultiline(m.MediaCaption); capText != "" && capText != body {
		lines = append(lines, capText)
	}
	if tr := normalizeExportMultiline(m.Transcript); tr != "" && tr != body {
		lines = append(lines, tr)
	}
	if len(lines) > 0 {
		return strings.Join(lines, "\n")
	}
	if m.MsgType != "" && m.MsgType != "text" {
		return "[" + m.MsgType + "]"
	}
	return ""
}

// addMediaToZip safely streams a single regular media file from disk into the zip archive
// at archive root under a sanitized, unique filename.
// Soft-skips (returns "", 0, nil) if the source file is missing, a symlink, non-regular,
// empty, or exceeds single-file/remaining byte budgets (leaving the zip stream untouched).
// Returns a non-nil error only on fatal zip archive write failures after a header is opened.
func addMediaToZip(zw *zip.Writer, localPath string, m Message, seq int, remainingBytes int64) (string, int64, error) {
	if remainingBytes <= 0 {
		return "", 0, nil
	}
	lfi, err := os.Lstat(localPath)
	if err != nil {
		return "", 0, nil
	}
	if lfi.Mode()&os.ModeSymlink != 0 || !lfi.Mode().IsRegular() {
		return "", 0, nil
	}
	src, err := os.Open(localPath)
	if err != nil {
		return "", 0, nil
	}
	defer func() { _ = src.Close() }()

	fi, err := src.Stat()
	if err != nil {
		return "", 0, nil
	}
	if !os.SameFile(lfi, fi) || !fi.Mode().IsRegular() || fi.Size() <= 0 {
		return "", 0, nil
	}
	if fi.Size() > maxZipSingleMediaBytes || fi.Size() > remainingBytes {
		return "", 0, nil
	}

	entryName := fmt.Sprintf("%08d-%s", seq, safeZipAttachmentName(m, localPath))
	method := zip.Deflate
	if isAlreadyCompressedExt(filepath.Ext(entryName)) {
		method = zip.Store
	}
	hdr := &zip.FileHeader{
		Name:     entryName,
		Method:   method,
		Modified: fi.ModTime(),
	}
	hdr.SetMode(0o600)
	if m.Timestamp > 0 {
		hdr.Modified = time.Unix(m.Timestamp, 0)
	}
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		return "", 0, fmt.Errorf("create zip entry %q: %w", entryName, err)
	}
	n, err := io.Copy(w, io.LimitReader(src, fi.Size()))
	if err != nil {
		return "", 0, fmt.Errorf("write zip entry %q: %w", entryName, err)
	}
	return entryName, n, nil
}

func safeZipAttachmentName(m Message, localPath string) string {
	raw := strings.TrimSpace(m.MediaFilename)
	if raw == "" {
		raw = filepath.Base(localPath)
	} else {
		raw = filepath.Base(raw)
	}
	ext := strings.ToLower(filepath.Ext(raw))
	stem := strings.TrimSuffix(raw, filepath.Ext(raw))
	if ext == "" || ext == "." || len(ext) > 10 {
		ext = inferMediaExt(m.MediaMime, m.MsgType, localPath)
	}
	cleanExt := sanitizeZipToken(strings.TrimPrefix(ext, "."))
	if cleanExt != "" {
		ext = "." + cleanExt
	} else {
		ext = ""
	}
	cleanStem := sanitizeZipToken(stem)
	if cleanStem == "" {
		cleanStem = sanitizeZipToken(firstNonEmptyStr(m.MsgType, "media"))
		if cleanStem == "" {
			cleanStem = "media"
		}
	}
	if len(cleanStem) > 64 {
		cleanStem = cleanStem[:64]
	}
	return cleanStem + ext
}

func sanitizeZipToken(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else if r == '.' || r == ' ' {
			if b.Len() > 0 && b.String()[b.Len()-1] != '_' {
				b.WriteByte('_')
			}
		}
	}
	return strings.Trim(b.String(), "_-.")
}

func inferMediaExt(mimeType, msgType, localPath string) string {
	if ext := strings.ToLower(filepath.Ext(localPath)); ext != "" && ext != "." && len(ext) <= 10 {
		return ext
	}
	if mimeType != "" {
		if exts, _ := mime.ExtensionsByType(mimeType); len(exts) > 0 {
			return exts[0]
		}
	}
	switch msgType {
	case "image":
		return ".jpg"
	case "video":
		return ".mp4"
	case "audio", "voice_note":
		return ".ogg"
	case "sticker":
		return ".webp"
	default:
		return ".bin"
	}
}

func isAlreadyCompressedExt(ext string) bool {
	switch strings.ToLower(ext) {
	case ".jpg", ".jpeg", ".png", ".webp", ".gif", ".heic", ".avif",
		".mp4", ".mov", ".m4v", ".webm", ".mkv", ".3gp",
		".mp3", ".ogg", ".opus", ".m4a", ".aac",
		".pdf", ".zip", ".gz", ".7z", ".rar", ".docx", ".xlsx", ".pptx":
		return true
	default:
		return false
	}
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

// uniqueExportPath avoids clobbering an existing auto-named export created in the
// same second (which also prevents Windows Access Denied when the earlier file is open).
func uniqueExportPath(p string) string {
	if _, err := os.Stat(p); os.IsNotExist(err) {
		return p
	}
	ext := filepath.Ext(p)
	base := strings.TrimSuffix(p, ext)
	for i := 2; i < 10000; i++ {
		cand := fmt.Sprintf("%s_%d%s", base, i, ext)
		if _, err := os.Stat(cand); os.IsNotExist(err) {
			return cand
		}
	}
	return p
}
