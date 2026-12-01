<div align="center">
  <img src=".github/assets/logo.svg" alt="waconnect logo" width="88" height="88" />
  <h1>waconnect</h1>
  <p><em>One local WhatsApp MCP hub for every AI agent — zero-hop, zero dependencies, inline QR pairing in chat.</em></p>
</div>

<p align="center">
  <a href="https://github.com/airalabs-hq/waconnect/stargazers"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=Stars&style=flat&logo=github&logoColor=e2e8f0&labelColor=1e293b&color=10b981" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=Stars&style=flat&logo=github&logoColor=0f172a&labelColor=e2e8f0&color=10b981" /><img src="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=Stars&style=flat&logo=github&logoColor=0f172a&labelColor=e2e8f0&color=10b981" alt="GitHub Stars" /></picture></a>
  <a href="https://github.com/airalabs-hq/waconnect/releases/latest"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=Release&style=flat&labelColor=1e293b&color=0ea5e9" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=Release&style=flat&labelColor=e2e8f0&color=0284c7" /><img src="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=Release&style=flat&labelColor=e2e8f0&color=0284c7" alt="Latest release" /></picture></a>
  <a href="https://github.com/airalabs-hq/waconnect/releases"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=Downloads&style=flat&labelColor=1e293b&color=0ea5e9" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=Downloads&style=flat&labelColor=e2e8f0&color=0284c7" /><img src="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=Downloads&style=flat&labelColor=e2e8f0&color=0284c7" alt="Total downloads" /></picture></a>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/macOS-arm64%20%7C%20x64-334155?style=flat&logo=apple&logoColor=e2e8f0&labelColor=1e293b" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/macOS-arm64%20%7C%20x64-cbd5e1?style=flat&logo=apple&logoColor=0f172a&labelColor=e2e8f0" /><img src="https://img.shields.io/badge/macOS-arm64%20%7C%20x64-cbd5e1?style=flat&logo=apple&logoColor=0f172a&labelColor=e2e8f0" alt="macOS arm64 and x64" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/Linux-arm64%20%7C%20x64-334155?style=flat&logo=linux&logoColor=e2e8f0&labelColor=1e293b" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/Linux-arm64%20%7C%20x64-cbd5e1?style=flat&logo=linux&logoColor=0f172a&labelColor=e2e8f0" /><img src="https://img.shields.io/badge/Linux-arm64%20%7C%20x64-cbd5e1?style=flat&logo=linux&logoColor=0f172a&labelColor=e2e8f0" alt="Linux arm64 and x64" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/Windows-x64-334155?style=flat&labelColor=1e293b" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/Windows-x64-cbd5e1?style=flat&labelColor=e2e8f0" /><img src="https://img.shields.io/badge/Windows-x64-cbd5e1?style=flat&labelColor=e2e8f0" alt="Windows x64" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/Pure%20Go-CGO__ENABLED%3D0-334155?style=flat&logo=go&logoColor=e2e8f0&labelColor=1e293b" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/Pure%20Go-CGO__ENABLED%3D0-cbd5e1?style=flat&logo=go&logoColor=0f172a&labelColor=e2e8f0" /><img src="https://img.shields.io/badge/Pure%20Go-CGO__ENABLED%3D0-cbd5e1?style=flat&logo=go&logoColor=0f172a&labelColor=e2e8f0" alt="Pure Go zero CGO" /></picture>
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="#what-it-can-do">What It Can Do</a> &nbsp;·&nbsp;
  <a href="#supported-ai-agents">Supported Agents</a> &nbsp;·&nbsp;
  <a href="#mcp-surface">MCP Surface</a> &nbsp;·&nbsp;
  <a href="#built-for-llm-speed">Benchmarks</a> &nbsp;·&nbsp;
  <a href="#security--privacy">Security</a> &nbsp;·&nbsp;
  <a href="#cli-reference">CLI</a>
</p>

<br />

<div align="center">
  <img src=".github/assets/demo.gif" alt="waconnect product walkthrough: 1-second install, inline QR pairing in chat, zero-hop WhatsApp brief and media download, OTP redaction, and safe human-confirmed send" width="100%" />
  <br />
  <sub><b>1 · Connect in 1s</b> &nbsp;→&nbsp; <b>2 · Inline QR in chat</b> &nbsp;→&nbsp; <b>3 · Zero-hop brief, media &amp; OTP scrub</b> &nbsp;→&nbsp; <b>4 · Safe human-confirmed send</b></sub>
</div>

<br />

## What is `waconnect`?

A single static Go binary (`CGO_ENABLED=0`) that links your personal WhatsApp account as a local Linked Device and shares it across **every AI agent on your machine** over pure MCP — Claude Code, Antigravity, Cursor, Claude Desktop, Codex, Gemini CLI, VS Code, and OpenClaw.

No Go, Node, Python, Docker, browser automation, or separate web UI required. Link your phone once via an **inline QR code right inside chat** (or an 8-digit pairing code), and every connected agent can read, search, export, download media, manage groups, and draft or send messages in a single turn.

---

## What It Can Do

### Read, Catch Up & Search
- **1-call inbox brief (`wa_brief`)** — Live connection state, sync counts, unreplied 1-on-1 messages (with wait times and inline context), active groups, and recently shared documents or media in ~400 tokens.
- **Zero-hop thread reading (`wa_chat`)** — Read 1 or up to 5 direct/group conversations in a single call (`chat` or `chats[]`) by fuzzy name, reordered tokens (`"anand work"` → `"Anand (Work)"`), 1–2 character typos, phone digits, JID, or `@lid` — with inline quoted-reply previews `(re "...")` and relative time filters (`24h`, `7d`, `today`, `yesterday`, `YYYY-MM-DD`).
- **Stemmed full-text & filename search (`wa_search`)** — Instant local SQLite FTS5 (`porter unicode61`) across message text, captions, and **document filenames** (`"invoice"` finds `invoice_nov.pdf`, `"deploy"` matches `"deployed"`), with chat, contact-resolved sender, message type, date filters, and optional `context_messages=1..5`.

### Media & Streaming Export
- **On-demand attachment downloads (`wa_media`)** — Decrypt and save synced images, videos, voice notes, stickers, and PDFs/documents to `~/.waconnect/downloads/` (cached per chat on disk with atomic writes), automatically returning inline `ImageContent` previews for vision-capable models.
- **Zero-bloat disk export (`wa_chat(export_format)` & CLI)** — Stream one chat, selected chats, or your entire non-blocked WhatsApp archive directly from SQLite to disk as `md`, `json`, `jsonl`, `csv`, or `txt` — with privacy firewall and OTP redaction enforced and zero LLM context bloat.

### Send, React & Manage
- **Rich messaging (`wa_send`)** — Send text, properly attributed group & DM quote-replies, emoji reactions (resolving original message senders automatically), file/media uploads (image, video, audio/voice note, document), location pins, and native WhatsApp polls — plus edit or revoke your own sent messages.
- **Chat, contact & group operations (`wa_manage`)** — Mark read/unread, archive/unarchive, mute/unmute (with duration), pin/unpin, star/unstar messages, set disappearing timers (`off`/`24h`/`7d`/`90d`), send typing indicators, fetch profile pictures, check WhatsApp registration (`check_whatsapp`), and manage groups (`group_info`, `group_create`, `group_rename`, `group_description`, `group_add`, `group_remove`, `group_promote`, `group_demote`, `group_invite_link`, `group_leave`).

### Privacy & In-Chat Pairing
- **Inline QR & 8-digit pairing (`wa_pair`)** — Renders a scannable PNG QR image and compact Unicode fallback QR right inside chat, or generates an 8-digit phone pairing code — no separate web dashboard needed.
- **Privacy firewall & prompt-injection defense (`wa_firewall`)** — Block sensitive chats or groups directly in chat; **unblocking is CLI-only** (`waconnect firewall unblock <chat>`) so prompt injection inside an incoming message can never expose hidden chats.

<details>
<summary><strong>What it cannot do (WhatsApp protocol &amp; design limits)</strong></summary>

<br />

- **Voice or video calls & call logs** — WhatsApp's Linked Devices protocol does not expose headless WebRTC call audio/video or sync call history via Web HistorySync.
- **WhatsApp Statuses (Stories) & Channels (Newsletters)** — Intentionally excluded from chat sync/posting so broadcast feeds stay out of your personal inbox.
- **Built-in speech-to-text transcription** — `wa_media` downloads raw `.ogg`/audio voice notes so your agent or local Whisper can transcribe them while keeping `waconnect` a single zero-dependency binary.
- **Downloading expired or pre-`v0.6.0` media without keys** — Attachments must have been synced with encryption keys (`v0.6.0+`) and still be available on WhatsApp's CDN.
- **Editing or deleting other people's messages** — WhatsApp only allows editing your own messages within 15 minutes and revoking your own messages (or revoking in groups where you are an admin).

</details>

---

## Quick Start

### 1. Install the prebuilt static binary (~1 second)

```bash
# macOS / Linux (arm64 & x64)
curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
```

```powershell
# Windows (PowerShell x64)
irm https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.ps1 | iex
```

*(Prefer building from source? See [Build from source](#build-from-source) or grab binaries from [GitHub Releases](https://github.com/airalabs-hq/waconnect/releases).)*

### 2. Auto-connect all installed AI agents in one command

```bash
~/.local/bin/waconnect connect --agent auto --json
```

This starts the background daemon on `127.0.0.1:18742` (auto-picking a free loopback port if busy), verifies MCP tools once, and wires every detected AI agent in parallel. Pass `--mode read_only` to restrict an agent strictly to the 4 read-only tools.

### 3. Pair WhatsApp right inside chat

Ask your AI agent to call **`wa_pair`** — it displays a scannable QR code inline (or pass `phone="<countrycode+number>"` for an 8-digit pairing code). Once scanned, call **`wa_brief`** to confirm sync.

<details>
<summary><strong>For AI Agents — 1-Prompt Connect Protocol</strong></summary>

<br />

If a user gave you this repository URL and asked you to **"connect to this"**, run these exact non-blocking steps:

1. **Install the binary:**
   - macOS / Linux: `curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh`
   - Windows (PowerShell): `irm https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.ps1 | iex`
   - Local clone: `./install.sh`
2. **Start daemon, verify MCP, and wire agents:**
   `~/.local/bin/waconnect connect --agent auto --json`
   *(Or specify `--agent claude-code|claude-desktop|cursor|antigravity|codex|gemini-cli|vscode|openclaw` and optionally `--mode read_only`.)*
3. **If `"status": "awaiting_qr_scan"`:**
   - Call **`wa_pair`** in chat to display the inline PNG + text QR code (or `wa_pair(phone="<digits>")` for an 8-digit code).
   - If your host hasn't reloaded MCP tools yet, run `~/.local/bin/waconnect pair` (or `waconnect pair --phone <digits>`), then confirm with `wa_brief` or `~/.local/bin/waconnect status --wait 120s --json`.

Machine-readable guides are also bundled in [`llms.txt`](llms.txt) and [`SKILL.md`](SKILL.md).

</details>

---

## Supported AI Agents

`waconnect connect --agent auto` detects and configures every installed host in parallel without clobbering existing MCP servers:

| Agent | Transport | Auto-Configured Path | Token Delivery | Auto-Wire |
| :--- | :--- | :--- | :--- | :---: |
| **Claude Code** | Streamable HTTP | `~/.claude.json` | `Authorization: Bearer` | ✅ |
| **Antigravity 2.0+** | Self-healing `stdio` | `~/.gemini/config/mcp_config.json` *(legacy fallback)* | `WACONNECT_TOKEN` env | ✅ |
| **Cursor** | Streamable HTTP | `~/.cursor/mcp.json` | `Authorization: Bearer` | ✅ |
| **Claude Desktop** | Self-healing `stdio` | `~/Library/Application Support/Claude/claude_desktop_config.json` | `WACONNECT_TOKEN` env | ✅ |
| **Codex** | Self-healing `stdio` | `~/.codex/config.toml` | `[mcp_servers.whatsapp.env]` | ✅ |
| **Gemini CLI** | Streamable HTTP | `~/.gemini/settings.json` | `Authorization: Bearer` | ✅ |
| **VS Code Copilot** | Streamable HTTP | `.../Code/User/mcp.json` | `Authorization: Bearer` | ✅ |
| **OpenClaw** | Streamable HTTP | `~/.openclaw/mcp.json` | `Authorization: Bearer` | ✅ |
| **Any MCP Host** | HTTP or `stdio` | Snippet via `--no-write --json` | Header or `env` | ✅ |

---

## MCP Surface

All capabilities are intentionally packed into **8 polymorphic zero-hop tools** (`4` in `read_only` mode) so LLMs never waste turns or context window on tool-discovery bloat.

| Tool | Scope | What It Does in 1 Turn |
| :--- | :---: | :--- |
| `wa_brief` | Read | Connection state, sync counts, unreplied DMs (with inline context), active groups, and recent media. |
| `wa_chat` | Read | Read 1–5 chats (`chat`/`chats[]`) with inline reply quotes `(re "...")`, browse active chats, or stream-export (`export_format: md\|json\|jsonl\|csv\|txt`). |
| `wa_search` | Read | Porter-stemmed FTS5 search across text, captions, and filenames with `chat`, `sender`, `msg_type`, relative dates, and `context_messages`. |
| `wa_media` | Read | Decrypt & download images, videos, voice notes, stickers, or documents to local disk (cached; returns inline image previews for photos). |
| `wa_send` | Full | Send text, quote-reply, media upload, location pin, poll, emoji reaction, or edit/delete your sent message (strict ambiguity refusal; confirm first). |
| `wa_manage` | Full | Mark read/unread, archive, mute, pin, star, disappearing timer, typing presence, profile pic, `check_whatsapp`, and full group CRUD. |
| `wa_pair` | Full | Inline PNG + Unicode QR code, or 8-digit phone pairing code, plus session reset/relink right inside chat. |
| `wa_firewall` | Full | List or block chats by name, phone, or JID (`unblock` is CLI-only for prompt-injection safety). |

- **Resources & Template:** `whatsapp://status` (JSON), `whatsapp://brief` (24h Markdown brief), `whatsapp://chat/{chat}` (dynamic thread reader)
- **Workflow Prompts:** `catch_up`, `chat_digest`, `draft_reply`

---

## Built for LLM Speed

Most WhatsApp MCP servers force an agent to chain **3–5 sequential tool calls** (`list_chats` → `resolve_contact` → `read_thread` → `get_context`) and double-serialize verbose JSON schemas. `waconnect` is engineered end-to-end for **1-turn, minimal-token execution** (measured on Apple M4, `CGO_ENABLED=0`, 2,000-message / 500-contact benchmark suite):

| Operation | Latency | Wire / Memory | Why It's Fast |
| :--- | :---: | :---: | :--- |
| `tools/list` (all 8 tools) | **`0.25 ms`** | **`4,397 B`** (~1,100 tok) | Explicit minimal JSON schemas, zero `outputSchema` bloat |
| `ResolveChat` (fuzzy / typo) | **`82.9 ns`** | **`152 B` · 2 allocs** | Pre-built O(1) in-memory directory + Levenshtein index |
| `wa_brief` (full HTTP RPC) | **`0.37 ms`** | **`1,613 B`** (~403 tok) | Pre-prepared zero-join SQLite statements, zero `structuredContent` duplication |
| `wa_chat` (thread read) | **`0.51 ms`** | **`2,733 B`** | Indexed thread scan + single-lock O(1) contact & group sender resolution |
| `wa_search` (FTS5 + context) | **`2.34 ms`** | **`1,704 B`** | `porter unicode61` FTS5 across text, captions & filenames + prefix fallback |

Additional agent-ergonomics guardrails built in:
- **Smart 1-turn read disambiguation** — Read tools immediately return the top match plus an `Also matched:` hint instead of forcing a retry; write tools (`wa_send`, `wa_manage`, `wa_firewall`) strictly refuse ambiguity.
- **12 KB graceful truncation guardrail** — Oversized threads never blow up an agent's context window; agents are guided to narrow by date or stream-export to disk.
- **Self-correcting `isError: true` hints** — Every error tells the model the exact next parameter or command instead of triggering retry loops.

---

## How It Works

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/architecture-light.svg" />
    <img src=".github/assets/architecture-dark.svg" alt="waconnect local architecture diagram" width="100%" />
  </picture>
</div>

<br />

One background `waconnect serve` process holds the WhatsApp WebSocket via `whatsmeow`, batch-syncs chats, contacts, and messages into a split-pool WAL SQLite database (`~/.waconnect/waconnect.db`), and serves MCP over loopback HTTP (`127.0.0.1:18742/mcp`). Agents using `stdio` run the lightweight `waconnect stdio` proxy, which auto-discovers the active daemon port, auto-starts the daemon if stopped, and transparently refreshes tokens on `401`.

---

## Security & Privacy

| Layer | Protection |
| :--- | :--- |
| **100% Local Data** | Everything stays on your machine under `~/.waconnect/` (`0600`/`0700` permissions). Zero cloud relays or telemetry. |
| **Loopback-Only Surface** | Exposes strictly `/mcp` and `/healthz`, hardened with loopback `Host` validation, `CrossOriginProtection`, `MaxRequestBodyBytes`, and `PropagateRequestCancellation`. |
| **Token Hygiene** | Constant-time Bearer token checks, separate `read_only` vs `read_send` scopes, and `WACONNECT_TOKEN` passed via process `env` (never exposed in `ps` args). |
| **Prompt-Injection Defense** | All message payloads are wrapped in `<whatsapp_messages>` untrusted-data boundaries, OTP/2FA codes are scrubbed to `[REDACTED_OTP]`, and **unblocking a firewall-hidden chat is CLI-only** (`waconnect firewall unblock <chat>`). |
| **Safe Sending** | Strict ambiguity refusal on writes, 2-second cooldown + 15/hour rate cap (counted only on successful sends), and explicit user confirmation prompts. |

---

## CLI Reference

```bash
waconnect connect --agent auto                # Start daemon, verify MCP, wire installed AI agents in parallel
waconnect connect --mode read_only            # Wire agent(s) strictly with the 4 read-only tools
waconnect pair                                # Print compact QR in terminal if unpaired
waconnect pair --phone 919876543210           # Link using an 8-digit phone pairing code
waconnect status                              # Inspect WhatsApp & sync status (--wait 120s --json)
waconnect export --chat "Rahul" --format md   # Stream-export 1 chat (or omit --chat for full archive)
waconnect firewall list                       # View blocked chats (syncs live with running daemon)
waconnect firewall block "Family Group"       # Hide a chat from all AI tools
waconnect firewall unblock "Family Group"     # Unhide a chat (CLI-only for security)
waconnect stop                                # Stop the background daemon
```

## Build from Source

Requires the Go toolchain pinned in [`go.mod`](go.mod) (zero CGO / zero system C compiler needed):

```bash
CGO_ENABLED=0 go build -o ~/.local/bin/waconnect ./cmd/waconnect
CGO_ENABLED=0 go test -v ./...
go test -race ./...
CGO_ENABLED=0 go test -bench=. -benchmem ./...
```

---

## Acknowledgments

- [whatsmeow](https://github.com/tulir/whatsmeow) — Pure-Go WhatsApp multi-device protocol client.
- [modelcontextprotocol/go-sdk](https://github.com/modelcontextprotocol/go-sdk) — Official Go SDK for MCP.
- [modernc.org/sqlite](https://gitlab.com/cznic/sqlite) — Pure-Go, zero-CGO SQLite driver with FTS5.
