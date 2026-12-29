# Security Policy

## Reporting a Vulnerability

`waconnect` handles personal WhatsApp sessions and local message databases, so we take security reports seriously.

**Please do not open a public GitHub issue for security vulnerabilities.**

Instead, report vulnerabilities privately via one of these channels:

1. **GitHub Private Vulnerability Reporting** (preferred): Open a draft advisory at https://github.com/airalabs-hq/waconnect/security/advisories/new
2. **Email:** `anandakrishnan@airaai.in` with `[waconnect security]` in the subject line

Include a clear description of the issue, reproduction steps, affected version (`waconnect version`), and potential impact. We aim to acknowledge reports within 48 hours and coordinate a fix before public disclosure.

## Supported Versions

Security fixes are shipped on the latest release on `main`.

| Version | Supported |
| :--- | :--- |
| `2.x` (latest) | Yes |
| `< 2.0` | No — please upgrade to the latest release |

## Security Model

- **Loopback-only daemon:** `waconnect serve` binds strictly to `127.0.0.1` / `::1` with Bearer token authentication stored in `~/.waconnect/`.
- **Local-only data:** Messages, SQLite FTS5 indexes, media downloads, call recordings, and Whisper transcripts stay on your machine.
- **Privacy firewall:** Blocked chats are hidden from all MCP tools and can only be unblocked from your local terminal (`waconnect firewall unblock`), preventing prompt-injected agents from unhiding sensitive chats.
- **OTP & credential scrubbing:** One-time passcodes and sensitive tokens are scrubbed from agent-facing tool output.
