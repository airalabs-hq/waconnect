package mcp

import (
	"bytes"
	"compress/zlib"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxPDFTextChars     = 12000
	maxPDFPreviewPages  = 3
	maxPDFPageImageSize = 400 << 10 // 400 KiB per rendered page JPEG
	maxPDFPureGoBytes   = 10 << 20  // 10 MiB cap for pure-Go stream scan
)

// extractPDFContent extracts readable text (using pdftotext, mutool, or a pure-Go PDF text
// stream fallback) and, when text is sparse (e.g., scanned invoices) and pdftoppm is installed,
// renders up to 3 page JPEG previews so vision-capable AI clients can read scanned PDFs too.
func extractPDFContent(ctx context.Context, pdfPath string) (text string, pageImages [][]byte) {
	text = extractPDFTextCLI(ctx, pdfPath)
	if text == "" {
		text = extractPDFTextPureGo(pdfPath)
	}
	text = strings.TrimSpace(text)
	if utf8.RuneCountInString(text) > maxPDFTextChars {
		text = strings.TrimSuffix(truncateRunes(text, maxPDFTextChars), "...") + "\n... [PDF text truncated]"
	}
	// If extracted text is sparse (likely a scanned PDF or image-heavy receipt), render page previews via pdftoppm.
	if utf8.RuneCountInString(text) < 200 {
		pageImages = renderPDFPageImages(ctx, pdfPath, maxPDFPreviewPages)
	}
	return text, pageImages
}

func extractPDFTextCLI(ctx context.Context, pdfPath string) string {
	if p, err := exec.LookPath("pdftotext"); err == nil {
		tCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		cmd := exec.CommandContext(tCtx, p, "-layout", "-f", "1", "-l", "10", pdfPath, "-")
		out := &limitedBuffer{max: maxPDFTextChars * 2}
		cmd.Stdout = out
		runErr := cmd.Run()
		cancel()
		if runErr == nil {
			if s := strings.TrimSpace(out.String()); s != "" {
				return s
			}
		}
	}
	if p, err := exec.LookPath("mutool"); err == nil {
		tCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		cmd := exec.CommandContext(tCtx, p, "draw", "-F", "txt", pdfPath, "1-10")
		out := &limitedBuffer{max: maxPDFTextChars * 2}
		cmd.Stdout = out
		runErr := cmd.Run()
		cancel()
		if runErr == nil {
			if s := strings.TrimSpace(out.String()); s != "" {
				return s
			}
		}
	}
	return ""
}

func renderPDFPageImages(ctx context.Context, pdfPath string, maxPages int) [][]byte {
	ppmPath, err := exec.LookPath("pdftoppm")
	if err != nil {
		return nil
	}
	tmpDir, err := os.MkdirTemp("", "wac-pdf-*")
	if err != nil {
		return nil
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	tCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	if maxPages <= 0 {
		maxPages = maxPDFPreviewPages
	}
	prefix := filepath.Join(tmpDir, "page")
	cmd := exec.CommandContext(tCtx, ppmPath, "-jpeg", "-r", "110", "-f", "1", "-l", strconv.Itoa(maxPages), "-scale-to", "960", pdfPath, prefix)
	if err := cmd.Run(); err != nil {
		return nil
	}
	matches, err := filepath.Glob(filepath.Join(tmpDir, "page-*.jpg"))
	if err != nil || len(matches) == 0 {
		return nil
	}
	sort.Strings(matches)
	out := make([][]byte, 0, min(len(matches), maxPages))
	for _, m := range matches {
		if len(out) >= maxPages {
			break
		}
		if raw, rErr := os.ReadFile(m); rErr == nil && len(raw) > 0 && len(raw) <= maxPDFPageImageSize {
			out = append(out, raw)
		}
	}
	return out
}

// extractPDFTextPureGo performs a lightweight zero-dependency extraction of literal PDF text
// operators (`(...) Tj` / `[...] TJ`) across raw and zlib FlateDecode streams.
func extractPDFTextPureGo(pdfPath string) string {
	f, err := os.Open(pdfPath)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxPDFPureGoBytes))
	if err != nil || !bytes.HasPrefix(raw, []byte("%PDF-")) {
		return ""
	}

	var parts []string
	totalRunes := 0
	appendChunk := func(chunk string) {
		chunk = strings.TrimSpace(chunk)
		if chunk == "" || totalRunes >= maxPDFTextChars {
			return
		}
		parts = append(parts, chunk)
		totalRunes += utf8.RuneCountInString(chunk) + 1
	}

	// Scan stream ... endstream blocks (decompressing zlib streams when applicable).
	// Per ISO 32000-1 §7.3.8.1, the `stream` keyword follows a dictionary (`>>`) or whitespace
	// and MUST be immediately followed by CRLF (`\r\n`) or LF (`\n`), preventing false matches
	// inside PDF names like `/BitStream` or `/bitstream`.
	pos := 0
	for totalRunes < maxPDFTextChars {
		sIdx := bytes.Index(raw[pos:], []byte("stream"))
		if sIdx < 0 {
			break
		}
		absIdx := pos + sIdx
		if absIdx > 0 && !isPDFStreamPrefix(raw[absIdx-1]) {
			pos = absIdx + len("stream")
			continue
		}
		afterKw := absIdx + len("stream")
		var streamStart int
		if afterKw+1 < len(raw) && raw[afterKw] == '\r' && raw[afterKw+1] == '\n' {
			streamStart = afterKw + 2
		} else if afterKw < len(raw) && raw[afterKw] == '\n' {
			streamStart = afterKw + 1
		} else {
			pos = afterKw
			continue
		}
		eIdx := bytes.Index(raw[streamStart:], []byte("endstream"))
		if eIdx < 0 {
			break
		}
		streamBytes := raw[streamStart : streamStart+eIdx]
		pos = streamStart + eIdx + len("endstream")

		decoded := streamBytes
		if zr, zErr := zlib.NewReader(bytes.NewReader(streamBytes)); zErr == nil {
			if dec, rErr := io.ReadAll(io.LimitReader(zr, 2<<20)); rErr == nil && len(dec) > 0 {
				decoded = dec
			}
			_ = zr.Close()
		}
		if txt := parsePDFTextOperators(decoded); txt != "" {
			appendChunk(txt)
		}
	}
	res := strings.Join(parts, "\n")
	if utf8.RuneCountInString(res) > maxPDFTextChars {
		res = truncateRunes(res, maxPDFTextChars)
	}
	return res
}

func isPDFStreamPrefix(b byte) bool {
	return b <= ' ' || b == '>'
}

func parsePDFTextOperators(stream []byte) string {
	if !bytes.Contains(stream, []byte("Tj")) && !bytes.Contains(stream, []byte("TJ")) {
		return ""
	}
	var out strings.Builder
	outRunes := 0
	inBT := false
	for i := 0; i < len(stream) && outRunes < maxPDFTextChars; i++ {
		if i+2 <= len(stream) && stream[i] == 'B' && stream[i+1] == 'T' && (i == 0 || isPDFDelim(stream[i-1])) {
			inBT = true
			continue
		}
		if i+2 <= len(stream) && stream[i] == 'E' && stream[i+1] == 'T' && inBT && (i == 0 || isPDFDelim(stream[i-1])) {
			inBT = false
			if out.Len() > 0 {
				out.WriteByte('\n')
				outRunes++
			}
			continue
		}
		if !inBT || stream[i] != '(' {
			continue
		}
		// Read PDF literal string (...) handling backslash escapes (including octal \ddd) & nested parens.
		depth := 1
		var lit strings.Builder
		i++
		for i < len(stream) && depth > 0 {
			ch := stream[i]
			if ch == '\\' && i+1 < len(stream) {
				i++
				esc := stream[i]
				switch esc {
				case 'n':
					lit.WriteByte('\n')
					i++
				case 'r':
					lit.WriteByte('\r')
					i++
				case 't':
					lit.WriteByte('\t')
					i++
				case 'b':
					lit.WriteByte('\b')
					i++
				case 'f':
					lit.WriteByte('\f')
					i++
				case '(', ')', '\\':
					lit.WriteByte(esc)
					i++
				case '\r':
					i++
					if i < len(stream) && stream[i] == '\n' {
						i++
					}
				case '\n':
					i++
				default:
					if esc >= '0' && esc <= '7' {
						val := int(esc - '0')
						i++
						for digits := 1; digits < 3 && i < len(stream) && stream[i] >= '0' && stream[i] <= '7'; digits++ {
							val = val*8 + int(stream[i]-'0')
							i++
						}
						b := byte(val & 0xFF)
						if b >= 32 && b < 127 {
							lit.WriteByte(b)
						} else if b == '\t' || b == '\n' || b == '\r' {
							lit.WriteByte(' ')
						} else if b >= 0xA0 {
							lit.WriteRune(rune(b))
						}
					} else {
						if esc >= 32 && esc < 127 {
							lit.WriteByte(esc)
						}
						i++
					}
				}
				continue
			}
			if ch == '(' {
				depth++
				lit.WriteByte(ch)
				i++
				continue
			}
			if ch == ')' {
				depth--
				if depth == 0 {
					break
				}
				lit.WriteByte(ch)
				i++
				continue
			}
			if ch >= 32 && ch < 127 {
				lit.WriteByte(ch)
				i++
			} else if ch == '\t' || ch == '\n' {
				lit.WriteByte(' ')
				i++
			} else if ch >= 0x80 {
				r, size := utf8.DecodeRune(stream[i:])
				if r != utf8.RuneError || size > 1 {
					lit.WriteRune(r)
					i += size
				} else {
					if ch >= 0xA0 {
						lit.WriteRune(rune(ch))
					}
					i++
				}
			} else {
				i++
			}
		}
		if s := strings.TrimSpace(lit.String()); s != "" && hasPrintableText(s) {
			if out.Len() > 0 && !strings.HasSuffix(out.String(), "\n") && !strings.HasSuffix(out.String(), " ") {
				out.WriteByte(' ')
				outRunes++
			}
			out.WriteString(s)
			outRunes += utf8.RuneCountInString(s)
		}
	}
	res := strings.TrimSpace(out.String())
	if utf8.RuneCountInString(res) > maxPDFTextChars {
		res = truncateRunes(res, maxPDFTextChars)
	}
	return res
}

func isPDFDelim(b byte) bool {
	return b <= ' ' || b == '/' || b == '[' || b == ']' || b == '(' || b == ')'
}

func hasPrintableText(s string) bool {
	letters := 0
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			letters++
		}
	}
	return letters > 0
}
