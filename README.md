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
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-181A1F?style=flat&labelColor=0B0C0F" /><source media="(prefers-color-scheme: light)" srcset="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-101114?style=flat&labelColor=F4F5F7" /><img src="https://img.shields.io/badge/macOS%20·%20Linux%20·%20Windows-Pure%20Go-101114?style=flat&labelColor=F4F5F7" alt="macOS, Linux, Windows, Pure Go" /></picture>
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

`waconnect` links your personal WhatsApp account as a local Linked Device and exposes it over MCP to Claude Code, Antigravity, Cursor, Codex, Windsurf, Zed, OpenCode, and 11 more local AI hosts.

No Node, Python, Docker, browser automation, or web UI. Your messages stay in a local SQLite database on your machine.

---

## Install

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/install-label-agent-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/install-label-agent-light.svg" />
    <img src=".github/assets/icons/install-label-agent-light.svg" alt="Ask your AI agent" width="151" height="24" />
  </picture>
</p>

```text
Install and connect https://github.com/airalabs-hq/waconnect
```

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/install-label-unix-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/install-label-unix-light.svg" />
    <img src=".github/assets/icons/install-label-unix-light.svg" alt="macOS &amp; Linux" width="179" height="24" />
  </picture>
</p>

```bash
curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
~/.local/bin/waconnect connect --agent auto
```

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/install-label-windows-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/install-label-windows-light.svg" />
    <img src=".github/assets/icons/install-label-windows-light.svg" alt="Windows" width="115" height="24" />
  </picture>
</p>

```powershell
irm https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.ps1 | iex
waconnect connect --agent auto
```

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/install-label-pair-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/install-label-pair-light.svg" />
    <img src=".github/assets/icons/install-label-pair-light.svg" alt="Pair inside chat" width="135" height="24" />
  </picture>
</p>

Open your agent and say **"Pair my WhatsApp"**, then scan the QR code from **WhatsApp → Linked Devices** (or give it your phone number for an 8-digit code). Add `--mode read_only` to restrict agents to reading only.

<details>
<summary>Automated agent setup protocol (<code>llms.txt</code> &amp; <code>SKILL.md</code>)</summary>

<br />

Machine-readable setup guides live in [`llms.txt`](llms.txt) and [`SKILL.md`](SKILL.md).

1. Run the platform installer above (or `./install.sh` from a local clone).
2. Run `~/.local/bin/waconnect connect --agent auto --json` (or `waconnect connect --agent auto --json` on Windows).
3. If status is `awaiting_qr_scan`, call `wa_pair` in chat (or `waconnect pair`), then confirm with `wa_brief`.

</details>

---

## Tools

8 consolidated tools (`~1,100` tokens total). Pass `--mode read_only` to expose only the 4 read tools.

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/tools-grid-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/tools-grid-light.svg" />
    <img src=".github/assets/tools-grid-light.svg" alt="8 waconnect MCP tools split into 4 Read-Only tools (wa_brief, wa_chat, wa_search, wa_media) and 4 Write and Control tools (wa_send, wa_manage, wa_pair, wa_firewall)" width="100%" />
  </picture>
</div>

<br />

| MCP Primitive | Available |
| :--- | :--- |
| **Resources** | `whatsapp://status` · `whatsapp://brief` · `whatsapp://chat/{chat}` |
| **Prompts** | `catch_up` · `chat_digest` · `draft_reply` |

<details>
<summary>What's intentionally not included</summary>

<br />

- **Calls & call logs.** Not exposed by WhatsApp's Linked Devices protocol.
- **Statuses (Stories) & Channels.** Kept out of sync so broadcast feeds don't clutter your inbox.
- **Built-in speech-to-text.** `wa_media` saves raw audio files so you can transcribe them with your own model or Whisper.
- **Editing or deleting others' messages.** Limited to your own messages per WhatsApp rules.

</details>

---

## Agents

<p align="center">Currently available to</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents-strip-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/agents-strip-light.svg" />
    <img src=".github/assets/agents-strip-light.svg" alt="18 supported AI agents: Claude Code, Antigravity, Cursor, Claude Desktop, Codex, Gemini CLI, VS Code, OpenClaw, Windsurf, OpenCode, Zed, Cline, Kiro, Trae, Roo Code, Amp, Goose, LM Studio" width="620" height="124" />
  </picture>
</p>

<p align="center">
  <b><code>waconnect connect --agent auto</code></b><br />
  detects and configures all 18 supported hosts automatically without touching your other MCP servers.
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/agents-note-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/agents-note-light.svg" />
    <img src=".github/assets/agents-note-light.svg" alt="Using another MCP client? Run waconnect connect --no-write --json to print a ready-to-paste config snippet." width="100%" />
  </picture>
</p>

---

## Speed

Measured on Apple M4 (`CGO_ENABLED=0`, 2,000 messages, 500 contacts).

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/benchmarks-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/benchmarks-light.svg" />
    <img src=".github/assets/benchmarks-light.svg" alt="waconnect benchmarks on Apple M4, ResolveChat 82.9 ns, tools/list 0.25 ms, wa_brief 0.37 ms, wa_chat 0.51 ms, wa_search 2.34 ms" width="100%" />
  </picture>
</div>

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

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/privacy-grid-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/privacy-grid-light.svg" />
    <img src=".github/assets/privacy-grid-light.svg" alt="waconnect privacy and safety guarantees, local only, loopback only, OTP scrubbing, CLI-only unblock, safe sending, and prompt isolation" width="100%" />
  </picture>
</div>

---

## CLI

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/cli-label-setup-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/cli-label-setup-light.svg" />
    <img src=".github/assets/icons/cli-label-setup-light.svg" alt="Setup and daemon" width="142" height="24" />
  </picture>
</p>

```bash
waconnect connect --agent auto       # Start daemon and wire installed agents
waconnect connect --mode read_only   # Wire with read-only tools only
waconnect status                     # Check link and sync state
waconnect stop                       # Stop the background daemon
```

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/cli-label-pair-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/cli-label-pair-light.svg" />
    <img src=".github/assets/icons/cli-label-pair-light.svg" alt="Pairing and export" width="139" height="24" />
  </picture>
</p>

```bash
waconnect pair                               # Print QR code in terminal
waconnect pair --phone 919876543210          # Pair with an 8-digit phone code
waconnect export --chat "Rahul" --format md  # Export one chat (omit --chat for all)
```

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/cli-label-firewall-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/cli-label-firewall-light.svg" />
    <img src=".github/assets/icons/cli-label-firewall-light.svg" alt="Privacy firewall" width="132" height="24" />
  </picture>
</p>

```bash
waconnect firewall list                      # List hidden chats
waconnect firewall block "Family Group"      # Hide a chat from all AI tools
waconnect firewall unblock "Family Group"    # Unhide a chat (terminal only)
```

---

## Build from Source

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/icons/build-label-go-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/icons/build-label-go-light.svg" />
    <img src=".github/assets/icons/build-label-go-light.svg" alt="Pure Go, zero CGO" width="167" height="24" />
  </picture>
</p>

```bash
git clone https://github.com/airalabs-hq/waconnect.git && cd waconnect
CGO_ENABLED=0 go build -o ~/.local/bin/waconnect ./cmd/waconnect
CGO_ENABLED=0 go test ./...
```

Requires Go 1.27+ (see [`go.mod`](go.mod)), with no CGO or external system libraries.

---

<p align="center">
  Built with <a href="https://github.com/tulir/whatsmeow">whatsmeow</a>, <a href="https://github.com/modelcontextprotocol/go-sdk">go-sdk</a>, and <a href="https://gitlab.com/cznic/sqlite">modernc.org/sqlite</a>.<br />
  <sub><a href="https://airaai.in">AiRA Labs</a> · <code>airaai.in</code></sub>
</p>
