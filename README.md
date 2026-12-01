# waconnect

**100% pure-MCP local-first WhatsApp hub that connects to all your AI agents — including inline QR pairing right inside chat.**

---

## For AI Agents (1-Prompt Connect Protocol)

If a user gave you this GitHub link and asked you to **"connect to this"**, follow these exact non-blocking steps:

1. **Install the single pure-Go binary** (zero Python, Node, Docker, web UI, or `gcc` needed):
   ```bash
   curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
   ```
   *(If you already cloned this repo locally, run `./install.sh` or `CGO_ENABLED=0 go build -o ~/.local/bin/waconnect ./cmd/waconnect`.)*

2. **Connect yourself in one non-blocking command** (auto-starts the background daemon, mints a scoped Bearer token, wires your MCP config, and verifies `tools/list`):
   ```bash
   ~/.local/bin/waconnect connect --agent auto --json
   ```
   *(Or specify `--agent claude-code|claude-desktop|cursor|antigravity|codex|gemini-cli|vscode|openclaw|<your-name>` and optionally `--mode read_only`.)*

3. **Pair WhatsApp right inside chat (if `"status": "awaiting_qr_scan"`):**
   - Call the **`wa_pair`** MCP tool — it returns an inline PNG QR image **and** compact text QR directly in chat (or pass `phone="<countrycode+number>"` to `wa_pair` for an 8-digit pairing code).
   - Once the user scans it, call `wa_status` (or `~/.local/bin/waconnect status --wait 120s --json`) to confirm `"paired": true`.

---

## Why `waconnect`?

- **Pure MCP, Zero Separate UI:** Everything happens inside your AI chat — QR / phone-code pairing (`wa_pair`), privacy firewalling (`wa_firewall`), inbox triage (`wa_unreplied`), search (`wa_search`), and messaging (`wa_send_message`).
- **One Linked Device → Unlimited AI Agents:** Runs one lightweight background daemon (`127.0.0.1:18742`, automatically picking a free loopback port if busy) serving both **Streamable HTTP** (`/mcp`) and a zero-state **`stdio` proxy shim** (`waconnect stdio`) — connect Claude Code, Cursor, Claude Desktop, Antigravity, Codex, Gemini CLI, VS Code, and OpenClaw simultaneously without SQLite lock fights or re-scanning QR codes.
- **Hardened Against Local MCP Exploits (`CVE-2026-46555`):** Mandatory per-agent Bearer tokens even on `127.0.0.1`, loopback `Host`/`Origin` DNS-rebinding guards, `0600` admin key, and zero arbitrary filesystem reads.
- **Privacy Firewall & OTP Scrubbing Built In:** Block sensitive chats (`wa_firewall`) so they never appear in search, threads, or unreplied lists, auto-scrub OTPs/2FA codes (`[REDACTED_OTP]`), and optionally restrict any agent with `--mode read_only` (exposing 7 read-only tools).
- **Compact 10-Tool Surface:** Token-efficient tools with native MCP `ToolAnnotations` instead of 40+ raw CRUD endpoints.

---

## MCP Tools

| Tool | Scope | What It Does |
| :--- | :--- | :--- |
| `wa_pair` | `read_send` | Displays an inline scannable QR code image (+ text QR) or generates an 8-digit phone pairing code right in chat. |
| `wa_status` | All | Connection state, sync counts, and this agent's active permission scope. |
| `wa_unreplied` | All | Non-archived chats where the last message is from someone else (daily inbox triage). |
| `wa_list_chats` | All | Recent chats with name/phone search and direct/group filters. |
| `wa_read_thread` | All | Chronological messages in a chat (resolved names/LIDs, OTP-redacted). |
| `wa_search` | All | Instant local SQLite FTS5 search across messages, captions, and transcripts. |
| `wa_group_digest` | All | Token-bounded slice of a chat/group over the last `N` hours + active participants. |
| `wa_resolve_contact` | All | Resolve a name, phone number, or `@lid` into canonical WhatsApp JIDs. |
| `wa_firewall` | `read_send` | List, block, or unblock chat JIDs from all AI agent access directly in chat. |
| `wa_send_message` | `read_send` | Send a WhatsApp message (confirm recipient + wording with user in chat first; rate-limited). |

---

## Common CLI Commands

```bash
waconnect connect --agent auto       # Start daemon, wire installed AI agents, verify MCP
waconnect connect --mode read_only   # Wire agent(s) with strictly the 7 read-only tools
waconnect pair                       # Print compact QR in terminal if unpaired
waconnect pair --phone 919876543210  # Link using an 8-digit phone code
waconnect status                     # Inspect WhatsApp & sync status
waconnect agents                     # List connected AI agents & scopes
waconnect stop                       # Stop the background daemon
```

## Build From Source

```bash
CGO_ENABLED=0 go build -o waconnect ./cmd/waconnect
go test ./...
```

> **Note:** `waconnect` connects to personal WhatsApp via the unofficial multi-device Web protocol (`whatsmeow`) locally from your own machine and IP. It never sends your chats or keys to third-party servers.
