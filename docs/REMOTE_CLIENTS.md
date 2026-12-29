# Docker, ChatGPT Connectors & Open WebUI Setup

`waconnect` speaks native **Streamable HTTP MCP** at `/mcp` with mandatory `Authorization: Bearer <token>` authentication — no separate bridge or Python wrapper needed.

---

## 1. Running `waconnect` in Docker

```bash
# Build and start in background (binds strictly to host 127.0.0.1:18742)
docker compose up -d --build

# Pair WhatsApp via terminal QR code or 8-digit phone number code
docker exec -it waconnect waconnect pair --dir /data
# or:
docker exec -it waconnect waconnect pair --dir /data --phone 919876543210

# Print your MCP Bearer tokens (stored inside the persistent /data volume)
docker exec waconnect cat /data/tokens.json

# Check full health & status
docker exec waconnect waconnect doctor --dir /data
```

Connect any MCP client on the host to:
- **URL:** `http://127.0.0.1:18742/mcp`
- **Header:** `Authorization: Bearer <full_or_read_only_token>`

> **Tip:** Use the `read_only` token from `/data/tokens.json` if you only want your AI client to read/search WhatsApp without sending messages, or enable `WACONNECT_FIREWALL_MODE=send_allowlist` in `docker-compose.yml` so outbound messages can only go to explicitly approved chats.

---

## 2. Connecting Open WebUI

Open WebUI natively supports Streamable HTTP MCP servers:

1. Start `waconnect` locally (`waconnect serve`) or via Docker (`docker compose up -d`).
2. Copy your token from `~/.waconnect/tokens.json` (or `/data/tokens.json` in Docker).
3. In Open WebUI: **Admin Panel → Settings → External Tools → Add Server**:
   - **Type:** `MCP (Streamable HTTP)`
   - **URL:** `http://127.0.0.1:18742/mcp` *(or `http://host.docker.internal:18742/mcp` if Open WebUI itself runs in Docker — start `waconnect serve --addr 0.0.0.0:18742 --allow-non-loopback` on a private bridge network)*
   - **Auth:** `Bearer` → paste your `full` or `read_only` token.
4. Click **Verify Connection** — all 9 `wa_*` tools (or 4 in `read_only` mode) appear immediately.

---

## 3. Connecting ChatGPT Connectors (Remote HTTPS MCP)

ChatGPT custom MCP connectors require a **public HTTPS endpoint** (they cannot reach `127.0.0.1` directly).

> **Security checklist before exposing over HTTPS:**
> 1. **Always terminate TLS** via a trusted tunnel such as [Tailscale Funnel](https://tailscale.com/kb/1223/funnel) or [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/) — never expose plain HTTP.
> 2. **Put the AI on a short leash** with `waconnect firewall mode send_allowlist` (or strict `allowlist`) and `waconnect firewall allow <chat>`, or use the `read_only` Bearer token.
> 3. Start `waconnect` with explicit non-loopback host opt-in behind your tunnel:
>    ```bash
>    waconnect serve --addr 127.0.0.1:18742 --allow-non-loopback
>    ```
>    *(Keep `--addr 127.0.0.1:18742` so only the local tunnel daemon can connect; `--allow-non-loopback` allows the tunnel's HTTPS `Host:` header.)*

Example with Cloudflare Quick Tunnel or named tunnel:
```bash
cloudflared tunnel --url http://127.0.0.1:18742
```

Then in **ChatGPT → Settings → Connectors → Create**:
- **MCP Server URL:** `https://<your-tunnel-domain>/mcp`
- **Authentication:** Bearer Token → paste your `read_only` or `full` token from `~/.waconnect/tokens.json`.

---

## 4. Privacy Firewall Modes ("Short Leash")

Control exactly what any connected AI client can see or message (CLI-only — AI clients can never widen permissions):

```bash
# Default: everything allowed except explicitly blocked chats
waconnect firewall mode blocklist
waconnect firewall block "Family Group"

# Strict allowlist: AI can ONLY see, search, and message approved chats
waconnect firewall allow "Alice"
waconnect firewall allow "+919876543210"
waconnect firewall mode allowlist

# Send-only allowlist: AI can read all unblocked chats, but can ONLY send/call approved chats
waconnect firewall mode send_allowlist

# Inspect active mode, allowed chats, and blocked chats
waconnect firewall list
```

---

## 5. Maintenance & Daemon Configuration

Create live-safe online backups (without stopping the daemon) and prune old synced history or cached downloads while keeping chats, contacts, LID mappings, and firewall rules intact:

```bash
# Live-safe SQLite VACUUM INTO snapshot (0600 permissions)
waconnect backup
waconnect backup --profile work --out /path/to/backups

# Preview or prune messages & cached downloads older than 90 days
waconnect prune --older-than 90d --dry-run
waconnect prune --older-than 90d
waconnect prune --older-than 30d --media-only
```

Key daemon flags and environment variables:

| Flag | Environment Variable | Purpose |
| :--- | :--- | :--- |
| `--proxy` | `WACONNECT_PROXY_URL` | Route WhatsApp connections through an HTTP/HTTPS/SOCKS5 proxy |
| `--webhook-secret` | `WACONNECT_WEBHOOK_SECRET` | HMAC-SHA256 signing secret for `--webhook-url` / `WACONNECT_WEBHOOK_URL` |
| `--wa-log-level` | `WACONNECT_WA_LOG_LEVEL` | WhatsApp protocol log level (`ERROR`, `WARN`, `INFO`, `DEBUG`) |
| — | `WACONNECT_DOWNLOAD_DIR` | Override media download directory (honored by `serve`, `export --format zip`, and `prune`) |
| — | `WACONNECT_MAX_INLINE_MEDIA_KB` | Max inline base64 media payload size in KB for MCP responses |
