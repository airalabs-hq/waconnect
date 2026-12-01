# waconnect

**Zero-hop, 1-turn pure-Go WhatsApp MCP hub for all AI agents — with inline QR pairing right inside chat.**

---

## What It Can Do

- **Read messages & browse chats (`wa_chat`):** Read any 1-on-1 or group conversation by name, phone number, JID, or `@lid`, get group digests, filter by time window (`24h`, `7d`, `today`, `yesterday`, or date ranges), or browse and search chats/contacts.
- **Catch up on your inbox (`wa_brief`):** Check connection status, unreplied 1-on-1 chats (with wait times and recent messages inline), active groups, and recently shared documents/media in one call.
- **Search your message history (`wa_search`):** Instant local full-text (FTS5) search across synced messages with filters for chat, sender, date, and message type (`text`, `voice_note`, `audio`, `document`, `image`, `video`, `link`, `poll`, `location`), returning surrounding context messages inline.
- **Send messages, quote-replies & emoji reactions (`wa_send`):** Send text messages, quote-replies, and emoji reactions by name, phone, or JID — refuses ambiguous names, confirms in chat before sending, and enforces rate limits (2s cooldown, 15 sends/hour).
- **Protect your privacy (`wa_firewall`):** Block or unblock specific chats/groups from AI access directly in chat, auto-scrub OTP/2FA codes (`[REDACTED_OTP]`), or wire an agent in strict `read_only` mode.
- **Pair WhatsApp right inside chat (`wa_pair`):** Link your account with an inline scannable PNG + text QR code or an 8-digit phone pairing code, and reset/relink sessions anytime (no separate web UI).
- **Connect all your AI agents locally:** Share one local WhatsApp Linked Device across Claude Code, Claude Desktop, Cursor, Antigravity, Codex, Gemini CLI, VS Code, and OpenClaw — messages and keys stay 100% on your machine.

### Not Supported
- Voice/video calls or call logs
- Sending media/file attachments or downloading raw image/audio files (indexes metadata, durations, filenames, and captions only)
- Editing/deleting messages, archiving/muting chats, managing groups, or WhatsApp Statuses/channels

---

## For AI Agents (1-Prompt Connect Protocol)

If a user gave you this GitHub link and asked you to **"connect to this"**, follow these exact non-blocking steps:

1. **Install the prebuilt static binary in ~1 second** (zero Go, Python, Node, Docker, or web UI needed):
   ```bash
   # macOS / Linux
   curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
   ```
   ```powershell
   # Windows (PowerShell)
   irm https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.ps1 | iex
   ```
   *(If you already cloned this repo locally, run `./install.sh` or `CGO_ENABLED=0 go build -o ~/.local/bin/waconnect ./cmd/waconnect`.)*

2. **Connect yourself in one non-blocking command** (auto-starts the background daemon, verifies MCP tools once, and wires all detected agents in parallel):
   ```bash
   ~/.local/bin/waconnect connect --agent auto --json
   ```
   *(Or specify `--agent claude-code|claude-desktop|cursor|antigravity|codex|gemini-cli|vscode|openclaw|<your-name>` and optionally `--mode read_only`.)*

3. **Pair WhatsApp right inside chat (if `"status": "awaiting_qr_scan"`):**
   - Call **`wa_pair`** — it returns an inline PNG QR image **and** compact text QR directly in chat (or pass `phone="<countrycode+number>"` to `wa_pair` for an 8-digit pairing code).
   - Once scanned, call `wa_brief` (or `~/.local/bin/waconnect status --wait 120s --json`) to confirm `"paired": true`.

---

## Why `waconnect` Is Fast for LLMs

Most WhatsApp MCP servers force an LLM to chain **3–5 sequential tool calls** (`list_chats` → `resolve_contact` → `read_thread` → `get_context`) and flood context windows with verbose JSON schemas and duplicate payloads. `waconnect` **v0.4.0** is engineered for **1-turn, ultra-low-token execution** (measured live on a 16,490-message / 430-chat SQLite DB):

- **Zero `outputSchema` / No 2× Payload Duplication:** `tools/list` dropped **4.4×** (`17.3 KB` → **`3.9 KB`**, ~983 tokens) and default `wa_brief` dropped **33.7×** (`52.4 KB` → **`1.56 KB`**, ~388 tokens, **0.7–2.1 ms** warm) via compact LLM-native text formatting.
- **Zero-Hop Composite Tools (6 total, 3 in `read_only`) + Native Resources (`whatsapp://status`, `whatsapp://brief`):** Pass natural names (`chat="Rahul"`), phone numbers, `@lids`, and relative dates (`after="7d"`, `"today"`) directly — resolved in **~84 µs** from an in-memory directory cache synced from your WhatsApp contacts & groups (`wa_chat` read: **`2.4 KB`**, **~2–4 ms**; `wa_search` FTS5: **`1.7 KB`**, **0.6–0.9 ms**).
- **Split WAL Pools + Partial Indexes + FTS5 Triggers + Batched `HistorySync`:** Dedicated concurrent read pool (`query_only=1`), single-transaction batch sync (`~20.4 ms` per 1,000 messages), `Brief` (`~1.05 ms`), and `FTS5WithContext` (`~4.56 ms`).
- **Hardened & Self-Healing:** Mandatory Bearer tokens on `127.0.0.1`, loopback `Host`/`Origin` DNS-rebinding guards, OTP scrubbing (`[REDACTED_OTP]`), in-chat privacy firewall (`wa_firewall`), auto-upgrading daemon, and a self-healing `stdio` proxy (`waconnect stdio --token ...`) that auto-refreshes tokens on `401`.

---

## MCP Tools (Zero-Hop)

| Tool | Scope | What It Does in 1 Call |
| :--- | :--- | :--- |
| `wa_brief` | All | Connection state, sync counts, unreplied direct chats (with recent messages inline), active groups, and recent media. |
| `wa_chat` | All | Pass `chat` (name, phone, JID, `@lid`) to auto-resolve and read messages/digest in 1 call, or omit `chat` to browse chats & contacts. |
| `wa_search` | All | FTS5 search with `chat`, `sender`, `msg_type` (`voice_note`, `document`, `link`, ...), relative dates (`7d`), and inline `context_before`/`context_after`. |
| `wa_send` | `read_send` | Send text or emoji reaction (`react_emoji`) by name, phone, or JID (refuses and lists candidates if ambiguous; confirm in chat first). |
| `wa_pair` | `read_send` | Inline PNG QR image + compact text QR, or 8-digit phone pairing code, right inside chat. |
| `wa_firewall` | `read_send` | List, block, or unblock chats by name, phone, or JID directly in chat. |

---

## Common CLI Commands

```bash
waconnect connect --agent auto       # Start daemon, verify MCP, wire installed AI agents in parallel
waconnect connect --mode read_only   # Wire agent(s) with strictly the 3 read-only tools
waconnect pair                       # Print compact QR in terminal if unpaired
waconnect pair --phone 919876543210  # Link using an 8-digit phone code
waconnect status                     # Inspect WhatsApp & sync status via wa_brief
waconnect stop                       # Stop the background daemon
```

## Build & Benchmark From Source

```bash
CGO_ENABLED=0 go build -o waconnect ./cmd/waconnect
CGO_ENABLED=0 go test -bench=. -benchmem ./...
```
