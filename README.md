# waconnect

**Zero-hop, 1-turn pure-Go WhatsApp MCP hub for all AI agents — with inline QR pairing right inside chat.**

---

## What It Can Do

- **Read messages & browse chats (`wa_chat`):** Read 1 or up to 5 direct/group conversations in a single call (`chat` or `chats[]`) by fuzzy name, typo, phone, JID, or `@lid` — with inline quoted-reply previews (`(re "...")`), time filters (`24h`, `7d`, `today`, `yesterday`, date ranges), or active chat/contact browsing.
- **Catch up on your inbox (`wa_brief`):** Check connection status, unreplied 1-on-1 chats (with wait times and recent messages inline), active groups, and recently shared documents/media in one call.
- **Search your message history (`wa_search`):** Instant local stemmed FTS5 search across message text, captions, and **document filenames** (so `"invoice"` finds `invoice_nov.pdf` and `"deploy"` finds `"deployed"`) with chat, sender, date, and `msg_type` filters plus optional surrounding context lines.
- **Send messages, quote-replies & emoji reactions (`wa_send`):** Send text messages, quote-replies, and emoji reactions by name, phone, or JID — strictly refuses ambiguous names, confirms in chat before sending, and enforces rate limits (2s cooldown, 15 sends/hour).
- **Protect your privacy & guard against prompt injection (`wa_firewall`):** Block or unblock specific chats/groups from AI access directly in chat, auto-scrub OTP/2FA codes (`[REDACTED_OTP]`), wrap untrusted chat text in `<whatsapp_messages>` delimiters, or wire an agent in strict `read_only` mode.
- **Pair WhatsApp right inside chat (`wa_pair`):** Link your account with an inline scannable PNG + text QR code or an 8-digit phone pairing code, and reset/relink sessions anytime (no separate web UI).
- **Full MCP Spec ergonomics across all AI agents:** Exposes 6 composite tools (`3` in `read_only`), 2 resources (`whatsapp://status`, `whatsapp://brief`), dynamic resource template `whatsapp://chat/{chat}`, and 3 built-in workflow prompts (`catch_up`, `chat_digest`, `draft_reply`) shared locally across Claude Code, Claude Desktop, Cursor, Antigravity, Codex, Gemini CLI, VS Code, and OpenClaw.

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
   - Call **`wa_pair`** — it returns an inline PNG QR image **and** compact text QR directly in chat (or pass `phone="<countrycode+number>"` to `wa_pair` for an 8-digit pairing code). *(If your agent host hasn't reloaded MCP tools yet, run `~/.local/bin/waconnect pair` or `~/.local/bin/waconnect pair --phone <digits>` right away.)*
   - Once scanned, call `wa_brief` (or `~/.local/bin/waconnect status --wait 120s --json`) to confirm `"paired": true`.

---

## Why `waconnect` Is Fast for LLMs

Most WhatsApp MCP servers force an LLM to chain **3–5 sequential tool calls** (`list_chats` → `resolve_contact` → `read_thread` → `get_context`) and flood context windows with verbose JSON schemas and duplicate payloads. `waconnect` **v0.5.0** is engineered for **1-turn, ultra-low-token execution** (Apple M4 `CGO_ENABLED=0` benchmarks):

- **Minimal Explicit Tool Schemas & Zero 2× Payload Duplication:** `tools/list` is **`2,443 B`** (~610 tokens — **7.1× smaller** than reflection-generated schemas, **`0.18 ms`** HTTP) and `wa_brief` is **`1,613 B`** (~403 tokens — **32.5× smaller**, **`0.77 ms`** HTTP), with automatic 12 KB graceful truncation guardrails.
- **Sub-Microsecond Fuzzy & Typo Resolution (`181.6 ns`, `152 B/op`):** Pre-built in-memory directory index supports exact, prefix, reordered token-set (`"anand work"` → `"Anand (Work)"`), and 1–2 edit typo matching — plus smart 1-turn read disambiguation (`Also matched:` hint on reads; strict refusal on `wa_send`/`wa_firewall`).
- **Pre-Prepared Zero-Join SQLite + Porter/Filename FTS5:** Cached read statements, in-memory active chat listing, partial media index, porter-stemmed + `media_filename` FTS5 (`Brief`: **`0.75 ms`**, `wa_chat`: **`0.82 ms`**, `wa_search`: **`2.92 ms`**, warm `connect`: **`17.8 ms`**).
- **MCP Spec & OWASP Hardened:** Stateless Streamable HTTP (`MaxRequestBodyBytes`, `PropagateRequestCancellation`), loopback `Host`/`Origin` guards, constant-time Bearer tokens, `<whatsapp_messages>` untrusted-data delimiters, OTP scrubbing (`[REDACTED_OTP]`), self-correcting `isError: true` hints, auto-upgrading daemon, and a self-healing `stdio` proxy that auto-refreshes tokens on `401`.

---

## MCP Tools, Resources & Prompts

| Tool | Scope | What It Does in 1 Call |
| :--- | :--- | :--- |
| `wa_brief` | All | Connection state, sync counts, unreplied direct chats (with recent messages inline), active groups, and recent media. |
| `wa_chat` | All | Pass `chat` or `chats[]` (up to 5) to fuzzy-resolve and read messages + inline reply quotes `(re "...")`, or omit to browse active chats. |
| `wa_search` | All | Porter-stemmed FTS5 search across text, captions, and filenames with `chat`, `sender`, `msg_type`, relative dates (`7d`), and optional `context_messages`. |
| `wa_send` | `read_send` | Send text, quote-reply, or emoji reaction (`react_emoji`) — strictly refuses if ambiguous; confirm with user first. |
| `wa_pair` | `read_send` | Inline PNG QR image + compact text QR, or 8-digit phone pairing code, right inside chat. |
| `wa_firewall` | `read_send` | List, block, or unblock chats by name, phone, or JID directly in chat. |

- **Resources & Template:** `whatsapp://status` (JSON), `whatsapp://brief` (24h Markdown brief), `whatsapp://chat/{chat}` (dynamic thread reader by name/phone/JID)
- **Workflow Prompts:** `catch_up`, `chat_digest`, `draft_reply`

---

## Common CLI Commands

```bash
waconnect connect --agent auto       # Start daemon, verify MCP, wire installed AI agents in parallel
waconnect connect --mode read_only   # Wire agent(s) with strictly the 3 read-only tools
waconnect pair                       # Print compact QR in terminal if unpaired
waconnect pair --phone 919876543210  # Link using an 8-digit phone code
waconnect status                     # Inspect WhatsApp & sync status via whatsapp://status
waconnect stop                       # Stop the background daemon
```

## Build & Benchmark From Source

```bash
CGO_ENABLED=0 go build -o waconnect ./cmd/waconnect
CGO_ENABLED=0 go test -bench=. -benchmem ./...
```
