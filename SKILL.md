---
name: waconnect
description: Connect this AI agent to the user's local personal WhatsApp via the 100% pure-MCP waconnect hub, pair via inline QR right in chat, triage unreplied chats, search history, manage the privacy firewall, and send messages safely.
---

# waconnect Skill

Use this skill when the user wants to connect their WhatsApp account or interact with their WhatsApp messages via pure MCP.

## Setup (if WhatsApp MCP tools are not yet loaded)

1. Check if `waconnect` is installed (`command -v waconnect || ls ~/.local/bin/waconnect`).
2. If missing, run `./install.sh` (from repo checkout) or:
   ```bash
   curl -fsSL https://raw.githubusercontent.com/airalabs-hq/waconnect/main/install.sh | sh
   ```
3. Run the non-blocking auto-connector:
   ```bash
   ~/.local/bin/waconnect connect --agent auto --json
   ```
4. If `"status": "awaiting_qr_scan"`, call the `wa_pair` MCP tool in chat to show the scannable QR code (or `wa_pair(phone="<digits>")` for an 8-digit phone code), then confirm with `wa_status` (or `waconnect status --wait 120s --json`).

## Tool Playbook

- **Pair / relink WhatsApp in chat:** `wa_pair` (QR image + text QR, or `phone` for 8-digit code, or `reset: true`)
- **Check health / permissions:** `wa_status`
- **Daily triage:** `wa_unreplied` (`only_direct: true` for 1-on-1 messages first)
- **Find a person or group:** `wa_resolve_contact` or `wa_list_chats`
- **Read context:** `wa_read_thread` (or `wa_group_digest` for noisy groups)
- **Search history:** `wa_search` (FTS5 across messages, captions, transcripts)
- **Manage blocked chats:** `wa_firewall` (`list`, `block`, `unblock`)
- **Send message:** `wa_send_message` — always confirm the exact recipient and message wording with the user in chat first.
