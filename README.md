# waconnect

**Zero-hop, 1-turn pure-Go WhatsApp MCP hub for all AI agents — with inline QR pairing right inside chat.**

---

## What It Can Do

- **Read messages, browse chats & export (`wa_chat`):** Read 1 or up to 5 direct/group conversations in a single call (`chat` or `chats[]`) by fuzzy name, typo, phone, JID, or `@lid` — with inline quoted-reply previews (`(re "...")`), time filters (`24h`, `7d`, `today`, `yesterday`, date ranges), active chat/contact browsing, **and fast zero-bloat disk export** (`export_format: "md" | "json" | "jsonl" | "csv" | "txt"` for 1 chat, multiple chats, or your entire non-blocked archive to `~/.waconnect/exports/`).
- **Catch up on your inbox (`wa_brief`):** Check connection status, unreplied 1-on-1 chats (with wait times and recent messages inline), active groups, and recently shared documents/media in one call.
- **Search your message history (`wa_search`):** Instant local porter-stemmed FTS5 search across message text, captions, and **document filenames** (so `"invoice"` finds `invoice_nov.pdf` and `"deploy"` finds `"deployed"`) with chat, sender, date, and `msg_type` filters plus optional surrounding context lines.
- **Download media & view photos (`wa_media`):** Decrypt and download synced images, videos, voice notes/audio, stickers, and documents to `~/.waconnect/downloads/` by `chat` + `message_id` — returning the local file path, MIME/size, and inline image previews for vision-capable AI agents.
- **Send messages, media, locations, polls, reactions & edit/delete (`wa_send`):** Send text, quote-replies, emoji reactions, file/media uploads (image, video, audio/voice note, document), location pins, and native WhatsApp polls — plus edit or delete/revoke your own sent messages (strictly refuses ambiguous recipients, asks confirmation in chat first, and enforces 2s / 15-hr rate limits).
- **Manage chats, contacts & groups (`wa_manage`):** Mark chats read/unread, archive/unarchive, mute/unmute (with duration), pin/unpin, star/unstar messages, set disappearing message timers (`off`/`24h`/`7d`/`90d`), send typing indicators, fetch profile picture URLs, check if phone numbers are on WhatsApp (`check_whatsapp`), and manage groups (`group_info`, `group_create`, `group_rename`, `group_description`, `group_add`, `group_remove`, `group_promote`, `group_demote`, `group_invite_link`, `group_leave`).
- **Protect your privacy & guard against prompt injection (`wa_firewall`):** Block specific chats/groups from AI access directly in chat (enforced across reads, search, media downloads, exports, sends, and management — while **unblocking is CLI-only** via `waconnect firewall unblock <chat>` so prompt injection can never expose hidden chats), auto-scrub OTP/2FA codes (`[REDACTED_OTP]`), wrap untrusted chat text in `<whatsapp_messages>` delimiters, pass stdio tokens via `WACONNECT_TOKEN` env (out of `ps`), or wire an agent in strict `read_only` mode.
- **Pair WhatsApp right inside chat (`wa_pair`):** Link your account with an inline scannable PNG + text QR code or an 8-digit phone pairing code, and reset/relink sessions anytime (no separate web UI).
- **Full MCP Spec ergonomics across all AI agents:** Exposes 8 polymorphic zero-hop tools (`4` in `read_only`), 2 resources (`whatsapp://status`, `whatsapp://brief`), dynamic resource template `whatsapp://chat/{chat}`, and 3 built-in workflow prompts (`catch_up`, `chat_digest`, `draft_reply`) shared locally across Claude Code, Claude Desktop, Cursor, Antigravity, Codex, Gemini CLI, VS Code, and OpenClaw.

### What It Cannot Do (WhatsApp Protocol & Design Limits)
- **Voice or video calls & call logs:** WhatsApp's Linked Devices protocol does not expose headless WebRTC call audio/video or sync call history via Web HistorySync.
- **WhatsApp Statuses (Stories) & Channels (Newsletters):** Intentionally excluded from chat sync/posting so broadcast feeds don't pollute your personal inbox.
- **Built-in audio speech-to-text transcription:** `wa_media` downloads raw `.ogg`/audio voice notes so your agent or local Whisper can transcribe them while keeping `waconnect` a single zero-dependency binary.
- **Downloading expired/pre-`v0.6.0` media without keys:** Media attachments must have been synced with encryption keys (`v0.6.0+`) and still be served by WhatsApp's CDN.
- **Editing/deleting other people's messages:** WhatsApp only permits editing your own messages within 15 minutes and revoking your own messages (or revoking in groups where you are an admin).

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

Most WhatsApp MCP servers force an LLM to chain **3–5 sequential tool calls** (`list_chats` → `resolve_contact` → `read_thread` → `get_context`) and flood context windows with verbose JSON schemas and duplicate payloads. `waconnect` **v0.6.0** packs the full WhatsApp feature set into **8 polymorphic zero-hop tools** engineered for **1-turn, ultra-low-token execution** (Apple M4 `CGO_ENABLED=0` benchmarks):

- **Minimal Explicit Tool Schemas & Zero 2× Payload Duplication:** All 8 full-feature tools serialize to **`4,393 B`** (~1,098 tokens, **`0.22 ms`** HTTP — **4× smaller** than reflection schemas) and `wa_brief` is **`1,613 B`** (~403 tokens — **32.5× smaller**, **`0.48 ms`** HTTP), with automatic 12 KB truncation guardrails and direct-to-disk streaming export.
- **Sub-Microsecond Fuzzy & Typo Resolution (`270 ns`, `152 B/op`):** Pre-built in-memory directory index supports exact, prefix, reordered token-set (`"anand work"` → `"Anand (Work)"`), and 1–2 edit typo matching — plus smart 1-turn read disambiguation (`Also matched:` hint on reads; strict refusal on `wa_send`/`wa_manage`/`wa_firewall`).
- **Pre-Prepared Zero-Join SQLite + Porter/Filename FTS5:** Cached read statements, in-memory active chat listing, partial media index, porter-stemmed + `media_filename` FTS5 (`Brief`: **`0.77 ms`**, `wa_chat`: **`0.68 ms`**, `wa_search`: **`2.63 ms`**, warm `connect`: **`17.8 ms`**).
- **MCP Spec & OWASP Hardened:** Stateless Streamable HTTP (`MaxRequestBodyBytes`, `PropagateRequestCancellation`), loopback `Host`/`Origin` guards, constant-time Bearer tokens, `<whatsapp_messages>` untrusted-data delimiters, OTP scrubbing (`[REDACTED_OTP]`), self-correcting `isError: true` hints, auto-upgrading daemon, and a self-healing `stdio` proxy that auto-refreshes tokens on `401`.

---

## MCP Tools, Resources & Prompts

| Tool | Scope | What It Does in 1 Call |
| :--- | :--- | :--- |
| `wa_brief` | All | Connection state, sync counts, unreplied direct chats (with recent messages inline), active groups, and recent media. |
| `wa_chat` | All | Read 1–5 chats (`chat`/`chats[]`) with inline reply quotes `(re "...")`, browse active chats, or stream-export (`export_format: md\|json\|jsonl\|csv\|txt`). |
| `wa_search` | All | Porter-stemmed FTS5 search across text, captions, and filenames with `chat`, `sender`, `msg_type`, relative dates (`7d`), and optional `context_messages`. |
| `wa_media` | All | Decrypt & download any image, video, voice note/audio, sticker, or document attachment to disk (plus inline image preview for small photos). |
| `wa_send` | `read_send` | Send text, quote-reply, media/file upload, location pin, poll, emoji reaction, or edit/delete your own message (refuses if ambiguous; confirm first). |
| `wa_manage` | `read_send` | Mark read/unread, archive, mute, pin, star, set disappearing timer, typing presence, profile pic, `check_whatsapp`, and full group management. |
| `wa_pair` | `read_send` | Inline PNG QR image + compact text QR, or 8-digit phone pairing code, right inside chat. |
| `wa_firewall` | `read_send` | List or block chats by name, phone, or JID directly in chat (unblocking is CLI-only for security). |

- **Resources & Template:** `whatsapp://status` (JSON), `whatsapp://brief` (24h Markdown brief), `whatsapp://chat/{chat}` (dynamic thread reader by name/phone/JID)
- **Workflow Prompts:** `catch_up`, `chat_digest`, `draft_reply`

---

## Common CLI Commands

```bash
waconnect connect --agent auto                # Start daemon, verify MCP, wire installed AI agents in parallel
waconnect connect --mode read_only            # Wire agent(s) with strictly the 4 read-only tools
waconnect pair                                # Print compact QR in terminal if unpaired
waconnect pair --phone 919876543210           # Link using an 8-digit phone code
waconnect status                              # Inspect WhatsApp & sync status via whatsapp://status
waconnect export --chat "Rahul" --format md   # Export a chat (or omit --chat for full archive) to md/json/jsonl/csv/txt
waconnect firewall list                       # List blocked chats (block/unblock via `waconnect firewall unblock <chat>`)
waconnect stop                                # Stop the background daemon
```

## Build & Benchmark From Source

```bash
CGO_ENABLED=0 go build -o waconnect ./cmd/waconnect
CGO_ENABLED=0 go test -bench=. -benchmem ./...
```
