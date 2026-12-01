package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RunStdioProxy bridges newline-delimited JSON-RPC over stdin/stdout to the single shared
// local waconnect Streamable HTTP daemon. This lets stdio-only clients (like Claude Desktop)
// share the exact same WhatsApp Linked Device and per-agent policy firewall without lock contention.
func RunStdioProxy(ctx context.Context, endpoint, token string, in io.Reader, out io.Writer) error {
	endpoint = strings.TrimSpace(endpoint)
	token = strings.TrimSpace(token)
	if endpoint == "" || token == "" {
		return fmt.Errorf("endpoint and token are required")
	}

	client := &http.Client{Timeout: 60 * time.Second}
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(line))
		if err != nil {
			writeRPCError(out, line, -32603, "failed to construct daemon request: "+err.Error())
			continue
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")

		resp, err := client.Do(req)
		if err != nil {
			writeRPCError(out, line, -32000, fmt.Sprintf("waconnect daemon unreachable at %s (run `waconnect connect` to start it): %v", endpoint, err))
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			writeRPCError(out, line, -32603, "failed reading daemon response: "+readErr.Error())
			continue
		}

		// 202 Accepted / 204 No Content is used for JSON-RPC notifications (no response expected).
		if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent || len(bytes.TrimSpace(body)) == 0 {
			continue
		}

		if resp.StatusCode >= 400 {
			writeRPCError(out, line, -32001, fmt.Sprintf("waconnect daemon returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body))))
			continue
		}

		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if strings.Contains(ct, "text/event-stream") {
			for _, msg := range extractSSEDataLines(body) {
				_, _ = fmt.Fprintln(out, msg)
			}
			continue
		}

		// Compact JSON onto one line for MCP stdio newline-delimited framing.
		var compact bytes.Buffer
		if err := json.Compact(&compact, body); err == nil {
			_, _ = fmt.Fprintln(out, compact.String())
		} else {
			_, _ = fmt.Fprintln(out, strings.TrimSpace(string(body)))
		}
	}
	return scanner.Err()
}

func extractSSEDataLines(raw []byte) []string {
	var msgs []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload != "" {
				msgs = append(msgs, payload)
			}
		}
	}
	return msgs
}

func writeRPCError(out io.Writer, reqLine []byte, code int, msg string) {
	var envelope struct {
		ID any `json:"id"`
	}
	_ = json.Unmarshal(reqLine, &envelope)
	if envelope.ID == nil {
		// Never emit an error response for a JSON-RPC notification without an ID.
		return
	}
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      envelope.ID,
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	}
	if b, err := json.Marshal(resp); err == nil {
		_, _ = fmt.Fprintln(out, string(b))
	}
}
