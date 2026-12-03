<div align="center">
  <br />
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/header-lockup-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/header-lockup-light.svg" />
    <img src=".github/assets/header-lockup-light.svg" alt="aira · waconnect" width="236" height="60" />
  </picture>
  <h1>waconnect</h1>
  <p><strong>WhatsApp for your local AI agents, over MCP.</strong></p>
  <p>One Go binary. Runs on your machine. Pair with a QR code right inside chat.</p>
</div>

<p align="center">
  <a href="https://github.com/airalabs-hq/waconnect/releases/latest"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=release&style=flat&labelColor=0B0C0F&color=181A1F" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=release&style=flat&labelColor=F4F5F7&color=101114" /><img src="https://img.shields.io/github/v/release/airalabs-hq/waconnect?label=release&style=flat&labelColor=F4F5F7&color=101114" alt="Latest release" /></picture></a>
  <a href="https://github.com/airalabs-hq/waconnect/releases"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=downloads&style=flat&labelColor=0B0C0F&color=181A1F" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=downloads&style=flat&labelColor=F4F5F7&color=101114" /><img src="https://img.shields.io/github/downloads/airalabs-hq/waconnect/total?label=downloads&style=flat&labelColor=F4F5F7&color=101114" alt="Total downloads" /></picture></a>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-181A1F?style=flat&labelColor=0B0C0F" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-101114?style=flat&labelColor=F4F5F7" /><img src="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-101114?style=flat&labelColor=F4F5F7" alt="macOS, Linux, Windows — Pure Go" /></picture>
  <a href="https://github.com/airalabs-hq/waconnect/stargazers"><picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=stars&style=flat&logo=github&logoColor=F7F8FA&labelColor=0B0C0F&color=181A1F" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=stars&style=flat&logo=github&logoColor=101114&labelColor=F4F5F7&color=101114" /><img src="https://img.shields.io/github/stars/airalabs-hq/waconnect?label=stars&style=flat&logo=github&logoColor=101114&labelColor=F4F5F7&color=101114" alt="GitHub Stars" /></picture></a>
</p>

<p align="center">
  <a href="#install">Install</a> &nbsp;·&nbsp;
  <a href="#tools">Tools</a> &nbsp;·&nbsp;
  <a href="#agents">Agents</a> &nbsp;·&nbsp;
  <a href="#speed">Speed</a> &nbsp;·&nbsp;
  <a href="#how-it-works">Architecture</a> &nbsp;·&nbsp;
  <a href="#privacy--safety">Privacy</a> &nbsp;·&nbsp;
  <a href="#cli">CLI</a>
</p>

<br />

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/demo-dark.gif" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/demo-light.gif" />
    <img src=".github/assets/demo-light.gif" alt="waconnect walkthrough" width="100%" />
  </picture>
</div>

<br />

`waconnect` links your personal WhatsApp account as a local Linked Device and exposes it over MCP to Claude Code, Antigravity, Cursor, Claude Desktop, Codex, Gemini CLI, VS Code, and OpenClaw.

No Node, Python, Docker, browser automation, or web UI. Your messages stay in a local SQLite database on your machine.

---

## Install

**1. Download the binary**

```bash
# macOS / Linux (arm64 & x64)
curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
```

```powershell
# Windows (PowerShell x64)
irm https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.ps1 | iex
```

**2. Connect your AI agents**

```bash
~/.local/bin/waconnect connect --agent auto --json
```

This starts the local daemon on `127.0.0.1:18742` and adds `whatsapp` to every detected agent config. Pass `--mode read_only` if you only want reading tools.

**3. Pair WhatsApp in chat**

Ask your agent to call `wa_pair` and scan the QR code from **WhatsApp → Linked Devices** (or pass your phone number for an 8-digit code). Once linked, ask for `wa_brief`.

<details>
<summary>Letting an AI agent install this for you?</summary>

<br />

Paste this repo URL and ask your agent to connect it. Machine-readable setup instructions live in [`llms.txt`](llms.txt) and [`SKILL.md`](SKILL.md):

1. Run the install script above (or `./install.sh` from a local clone).
2. Run `~/.local/bin/waconnect connect --agent auto --json`.
3. If status is `awaiting_qr_scan`, call `wa_pair` in chat (or `~/.local/bin/waconnect pair`), then confirm with `wa_brief`.

</details>

---

## Tools

8 tools total (`4` in `read_only` mode):

| Tool | Mode | What it does |
| :--- | :--- | :--- |
| `wa_brief` | Read | Connection status, unreplied DMs, active groups, and recent media in one call. |
| `wa_chat` | Read | Read up to 5 chats by name, typo, phone, or JID; browse recent chats; or export to `md`, `json`, `jsonl`, `csv`, or `txt`. |
| `wa_search` | Read | Full-text search across messages, captions, and document filenames with chat, sender, type, date, and context filters. |
| `wa_media` | Read | Download synced photos, videos, voice notes, stickers, or documents to `~/.waconnect/downloads/`. |
| `wa_send` | Full | Send text, replies, files, locations, polls, or reactions; edit or delete your own sent messages. |
| `wa_manage` | Full | Mark read/unread, archive, mute, pin, star, disappearing timers, typing status, profile pics, and group management. |
| `wa_pair` | Full | Pair or relink WhatsApp via inline QR code or 8-digit phone code inside chat. |
| `wa_firewall` | Full | Hide private chats from all AI tools (`unblock` is CLI-only). |

Also exposes MCP resources (`whatsapp://status`, `whatsapp://brief`, `whatsapp://chat/{chat}`) and prompts (`catch_up`, `chat_digest`, `draft_reply`).

<details>
<summary>What's intentionally not included</summary>

<br />

- **Calls & call logs** — not exposed by WhatsApp's Linked Devices protocol.
- **Statuses (Stories) & Channels** — kept out of sync so broadcast feeds don't clutter your inbox.
- **Built-in speech-to-text** — `wa_media` saves raw audio files so you can transcribe them with your own model or Whisper.
- **Editing or deleting others' messages** — limited to your own messages per WhatsApp rules.

</details>

---

## Agents

`waconnect connect --agent auto` configures installed hosts without touching your other MCP servers:

| | Agent | Transport | Config Path |
| :---: | :--- | :--- | :--- |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/claudecode-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/claudecode-light.svg" /><img src=".github/assets/agents/claudecode-light.svg" alt="Claude Code" width="18" height="18" /></picture> | **Claude Code** | HTTP | `~/.claude.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/antigravity-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/antigravity-light.svg" /><img src=".github/assets/agents/antigravity-light.svg" alt="Antigravity 2.0+" width="18" height="18" /></picture> | **Antigravity 2.0+** | `stdio` | `~/.gemini/config/mcp_config.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/cursor-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/cursor-light.svg" /><img src=".github/assets/agents/cursor-light.svg" alt="Cursor" width="18" height="18" /></picture> | **Cursor** | HTTP | `~/.cursor/mcp.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/claude-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/claude-light.svg" /><img src=".github/assets/agents/claude-light.svg" alt="Claude Desktop" width="18" height="18" /></picture> | **Claude Desktop** | `stdio` | `~/Library/Application Support/Claude/claude_desktop_config.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/codex-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/codex-light.svg" /><img src=".github/assets/agents/codex-light.svg" alt="Codex" width="18" height="18" /></picture> | **Codex** | `stdio` | `~/.codex/config.toml` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/gemini-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/gemini-light.svg" /><img src=".github/assets/agents/gemini-light.svg" alt="Gemini CLI" width="18" height="18" /></picture> | **Gemini CLI** | HTTP | `~/.gemini/settings.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/githubcopilot-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/githubcopilot-light.svg" /><img src=".github/assets/agents/githubcopilot-light.svg" alt="VS Code Copilot" width="18" height="18" /></picture> | **VS Code Copilot** | HTTP | `.../Code/User/mcp.json` |
| <picture><source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents/openclaw-dark.svg" /><source media="(prefers-color-scheme: light)" srcset=".github/assets/agents/openclaw-light.svg" /><img src=".github/assets/agents/openclaw-light.svg" alt="OpenClaw" width="18" height="18" /></picture> | **OpenClaw** | HTTP | `~/.openclaw/mcp.json` |

Using another MCP client? Run `waconnect connect --no-write --json` to print a ready-to-paste config snippet.

---

## Speed

Measured on Apple M4 (`CGO_ENABLED=0`, 2,000 messages, 500 contacts):

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/benchmarks-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/benchmarks-light.svg" />
    <img src=".github/assets/benchmarks-light.svg" alt="waconnect benchmarks: 0.25 ms tools/list, 82.9 ns ResolveChat, 0.37 ms wa_brief" width="100%" />
  </picture>
</div>

<br />

| Operation | Latency | Size |
| :--- | :---: | :---: |
| `tools/list` (all 8 tools) | `0.25 ms` | `4,397 B` (~1,100 tok) |
| `ResolveChat` (fuzzy / typo) | `82.9 ns` | `152 B` · 2 allocs |
| `wa_brief` (full HTTP RPC) | `0.37 ms` | `1,613 B` (~403 tok) |
| `wa_chat` (thread read) | `0.51 ms` | `2,733 B` |
| `wa_search` (FTS5 + context) | `2.34 ms` | `1,704 B` |

---

## How It Works

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/architecture-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/architecture-light.svg" />
    <img src=".github/assets/architecture-light.svg" alt="waconnect local architecture" width="100%" />
  </picture>
</div>

<br />

One background `waconnect serve` process holds the WhatsApp connection via `whatsmeow`, syncs into SQLite (`~/.waconnect/waconnect.db`), and serves MCP on `127.0.0.1:18742/mcp`. Agents using `stdio` talk through `waconnect stdio`, which auto-starts the daemon if it isn't running.

---

## Privacy & Safety

- **Local only** — Everything stays under `~/.waconnect/` (`0600`/`0700`). Zero cloud relays or telemetry.
- **Loopback only** — Listens strictly on `127.0.0.1` with scoped Bearer tokens (`read_only` or `read_send`).
- **OTP scrubbing** — Verification codes are replaced with `[REDACTED_OTP]` before reaching any model.
- **CLI-only unblock** — Private chats can be hidden in chat via `wa_firewall`, but can only be unblocked from your terminal.
- **Safe sending** — Ambiguous recipient names are refused, sends are rate-capped (`15/hr`, `2s` cooldown), and incoming messages are wrapped in `<whatsapp_messages>` tags.

---

## CLI

```bash
waconnect connect --agent auto                # Start daemon and wire installed agents
waconnect connect --mode read_only            # Wire with read-only tools
waconnect pair                                # Print QR code in terminal
waconnect pair --phone 919876543210           # Pair with an 8-digit code
waconnect status                              # Check connection and sync state
waconnect export --chat "Rahul" --format md   # Export one chat (omit --chat for all)
waconnect firewall list                       # List hidden chats
waconnect firewall block "Family Group"       # Hide a chat from AI tools
waconnect firewall unblock "Family Group"     # Unhide a chat (terminal only)
waconnect stop                                # Stop the background daemon
```

---

## Build from Source

Requires Go (see [`go.mod`](go.mod)), no CGO needed:

```bash
CGO_ENABLED=0 go build -o ~/.local/bin/waconnect ./cmd/waconnect
CGO_ENABLED=0 go test ./...
```

---

<p align="center">
  Built with <a href="https://github.com/tulir/whatsmeow">whatsmeow</a>, <a href="https://github.com/modelcontextprotocol/go-sdk">go-sdk</a>, and <a href="https://gitlab.com/cznic/sqlite">modernc.org/sqlite</a>.<br />
  <sub><a href="https://airaai.in">AiRA Labs</a> · <code>airaai.in</code></sub>
</p>
