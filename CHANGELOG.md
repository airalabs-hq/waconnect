# Changelog

All notable changes to `waconnect` are documented in this file.

The release workflow automatically publishes the matching version section below as the GitHub Release notes (and falls back to categorized commit notes if a tag has no entry here yet).

## [v2.0.2] — Protocol Hardening, Presence Keepalive, App-State Recovery & Device Overrides

### WhatsApp Reliability & Protocol Hardening
- **Updated `whatsmeow` (`v1060380832`):** Upgraded `go.mau.fi/whatsmeow` to `2026-12-22` (`64f7de6`), preventing `Client outdated (405)` connect errors and adding pair-code `refresh_code` notifications, bot-forwarded message unwrapping, and `sqlstore` buffered event-hash cleanup fixes.
- **Linked-device presence keepalive:** Pulses a brief `PresenceAvailable` → `PresenceUnavailable` heartbeat on connect and every 12 hours while connected, preventing WhatsApp's 14-day `"Logging out in N days"` companion-device warning without keeping your account permanently shown as Online or suppressing mobile push notifications.
- **App-state divergence auto-recovery:** Added serialized full-collection resync recovery (`FetchAppState(name, true, false)` + retry) across all 15 `SendAppState` operations (`star`, `archive`, `mute`, `pin`, `mark_read`, `delete_for_me`, `clear_chat`, `delete_chat`, labels, contacts, lock chat, status mute, push name) so `ErrMismatchingLTHash` / MAC conflicts self-heal without re-pairing.
- **LID-addressed group mentions:** `SendText` and `SendMedia` now cache group `AddressingMode`, harvest participant `LID ↔ PN` mappings during group sync, preserve explicit `@lid` mentions, and resolve phone mentions to `@lid` inside LID-addressed groups while enforcing the privacy firewall on both aliases.
- **History-sync embedded reactions & official WhatsApp system account:** Persisted reactions embedded directly on `WebMessageInfo.GetReactions()` during history sync (ordered beneath standalone reaction updates/removals), and prevented WhatsApp's system JID (`0@s.whatsapp.net`) from displaying phone `0` / `+0`.

### Security, Packaging & CLI
- **Owner-only (`0600`) SQLite databases:** Locked down `waconnect.db`, `whatsmeow.db`, and their `-wal`/`-shm` sidecars to `0600` on open.
- **Flexible Linked Devices overrides:** Extended `--device-name` and `--device-platform` overrides to `waconnect connect`, `waconnect pair`, and `wa_pair(device_name=..., device_platform=...)` while keeping `"waconnect"` as the default.
- **Distribution & repository standards:** Added `MIT` `LICENSE`, Official MCP Registry manifest (`server.json`) + OIDC publish workflow, Glama maintainer manifest (`glama.json`), official Homebrew tap (`brew install airalabs-hq/tap/waconnect`), PR/push Go CI workflow (`vet`, `CGO_ENABLED=0` tests, `-race`, 6-target cross-builds), `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, and issue/PR templates.

## [v2.0.1] — Linked Devices Identity (`waconnect`)

- **WhatsApp Linked Devices name (`waconnect`):** Newly paired sessions now identify as **`waconnect`** on WhatsApp's Linked Devices screen instead of `whatsmeow`'s default `"whatsmeow"` label, while leaving `BaseClientPayload.UserAgent` untouched and preserving all existing paired sessions without requiring re-linking.
- **Configurable device name & platform icon:** Added `WACONNECT_DEVICE_NAME` / `waconnect serve --device-name` and optional `WACONNECT_DEVICE_PLATFORM` / `waconnect serve --device-platform` (default `unknown` for a plain label; supports `desktop`, `chrome`, `firefox`, `safari`, `edge`, etc.).

## [v2.0.0] — Native Voice & Video Calling + Dual-Track Call Recording, Full Phone-App Parity & 2.8x Performance Overhaul

### Native WhatsApp Voice & Video Calling + Call Recording (`wa_call` & `waconnect calls`)
- **Pure-Go native 1:1 calling (`wa_call`):** Place and answer real WhatsApp voice and video calls directly from MCP (`action="call"`, `answer`, `reject`, `hangup`, `status`, `video` with `start`/`accept`/`stop`/`pause`/`resume`/`orient`, and in-call `react` emoji) using pure-Go `agentcaller` (`CGO_ENABLED=0`, zero external system libraries, preserving existing `whatsapp_session.db` pairings).
- **Automatic dual-track call recording + MP4 muxing:** Runs a 60 ms ticker-driven mixer that records BOTH sides of every call (peer incoming audio mixed with local played/TTS outgoing audio, even when either side is muted) into canonical 16 kHz 16-bit PCM `.wav` files under `~/.waconnect/recordings/` (`0600` permissions), captures incoming H.264 video (`.h264`) during video calls or mid-call video upgrades, automatically muxes `.h264` + `.wav` into playable `.mp4` at measured FPS when `ffmpeg` is installed, and persists metadata to SQLite (`call_recordings`, schema v12).
- **Audio playback, local TTS & call transcription:** Play safe audio files (`.wav`/`.mp3`/`.ogg`/`.opus`, plus `ffmpeg` transcode fallback) or speak text directly into live calls (`speak="..."` via macOS built-in `say`, Linux `espeak-ng`/`espeak`, or `WACONNECT_TTS_CMD`), and transcribe recorded calls locally with `wa_call(action="recordings", call_id=..., transcribe=true)` (with OTP redaction).
- **WhatsApp Call Links (`wa_call(action="link")`):** Create and preview shareable `https://call.whatsapp.com/voice/...` and `/video/...` links for group or 1:1 calls, and browse or inspect saved call recordings from the terminal via `waconnect calls [--call-id <id>]`.

### Full WhatsApp Phone-App Parity (`wa_manage`, `wa_chat`, `wa_media`)
- **In-chat pinned & kept messages:** Pin/unpin messages inside chats (`pin_message` with `24h`/`7d`/`30d` duration, `unpin_message`) and keep/unkeep disappearing messages (`keep_message`, `unkeep_message`), syncing live events and rendering `[pinned]` and `[kept]` markers inline in `wa_chat`.
- **Encrypted Event RSVP tallies & Comments:** Decrypt incoming `EncEventResponseMessage` and `EncCommentMessage`, parse `CommentMessage` and `GroupInviteMessage`, persist own RSVPs immediately, and render inline `{RSVP: going: N [...] / maybe: M [...]}` tallies inside `wa_chat`.
- **Automatic CDN MediaRetry recovery:** Handle `*events.MediaRetry` notifications and automatically request phone media re-uploads on HTTP 404/410 downloads in `wa_media`.
- **Contacts, Statuses, Groups, Channels & Account parity:** Added `contacts_list`/`contact_save`/`contact_delete`, `lock_chat`/`unlock_chat`, `status_mute`/`status_unmute`/`status_reply`, audio/voice & styled text Statuses, `set_presence`, `order_details`, `group_list`, `community_create`, `channel_delete_post`, `channel_live_updates`, `typing` audio recording indicator (`duration="recording"`), vCard contact forwarding with view-once forward refusal, `audio/ogg; codecs=opus` voice-note MIME, and resolved human display names across `group_info`, `group_requests`, `community_participants`, and `blocklist`.
- **Native WhatsApp phone-style chat export (`wa_chat` & `waconnect export`):** Added `export_format="whatsapp"` (native `WhatsApp_Chat_with_<Name>.txt` format `DD/MM/YYYY, HH:MM - Sender: Message` preserving multi-line bodies, `<Media omitted>`, and deleted-message placeholders) and `export_format="zip"` (native `.zip` archive bundling `_chat.txt` with `<attached: ...>` references alongside downloaded media files, with symlink/zip-slip/size guards, OTP redaction, and SQL-level privacy firewall enforcement).

### Performance, Security, Reliability & Installer Hardening
- **Up to 2.8x faster hot paths & streaming downloads:** Added SQLite v10–v12 composite indexes (`idx_messages_chat_ts_id`, `idx_chats_lid`, `idx_call_rec_chat_ts`), 64 MiB `mmap_size`, `PRAGMA optimize` on shutdown, O(1) in-memory count/name/reaction caches, zero-alloc `canonicalJIDKey`, 5ns ASCII fast-path in `RedactOTP`, zero-alloc MCP formatters (`wa_chat` 2.8x faster, `wa_brief` 2.2x faster, -40% B/op), and direct-to-disk streaming downloads via `DownloadMediaWithPathToFile`.
- **Defense-in-depth security:** Persistent `blocked_chats` table surviving `DeleteChatLocal` with SQL-level blocked exclusion across search/statuses/call recordings, canonicalized AD-stripped/case-insensitive/`@lid`/raw-phone firewall matching across all 9 tools, symlink-safe single-open upload path guards (`SafeReadUploadFile` / zero-RAM `SafeValidateUploadPath`) blocking `whatsapp_session.db`, `tokens.json`, `daemon.json`, sibling profiles, and `~/.ssh`/`~/.aws`/etc., loopback-only bind enforcement, atomic send/call rate-limit reservation with rollback, and fail-closed SHA-256 verification in `install.sh` and `install.ps1` (plus Windows ARM64 support and atomic running-binary upgrades).
- **Reliability & developer ergonomics:** Preserved archived group state across reconnects, atomic live unread increments, cross-platform authenticated `POST /shutdown`, zero data races under `go test -race ./...`, JSONC comment/trailing-comma parsing for VS Code & Zed configs, `whisper-cli` auto-detection with backend fallthrough + 2 MiB output cap, and unambiguous `waconnect firewall` CLI flag/subcommand parsing.

## [v0.10.0] — Reactions Storage, Native Events & RSVPs, WhatsApp Labels, Status Media & Full Protocol Parity

### Reactions, Events & Group Moderation
- **Persisted reactions & inline tallies:** Store incoming, outgoing, history-synced, and Community announcement (`EncReactionMessage`) emoji reactions in SQLite schema v9 (`reactions` table), emit live `reaction` events over SSE/webhooks, and render inline tallies (e.g. `{👍×2, ❤️}`) directly inside `wa_chat`.
- **Native WhatsApp Events & encrypted RSVPs (`wa_send`):** Create native calendar events (`event_name`, `event_start`, optional `event_end`, `body`, `event_link`) with 32-byte `MessageSecret`, and send encrypted `going` / `not_going` / `maybe` RSVPs (`event_rsvp` + `reply_to_id`) using HKDF-SHA256 + AES-256-GCM.
- **Delete for me & group-admin delete (`wa_manage` / `wa_send`):** Added `delete_for_me` (appstate single-message removal with optional `delete_media=true` and automatic chat preview refresh) and upgraded `wa_send(delete_message_id=...)` so group admins can delete other members' messages for everyone.

### WhatsApp Labels, Statuses & Links
- **WhatsApp Business Labels (`wa_manage` & `wa_chat`):** Added `label_list`, `label_edit` (create/rename/delete), `label_chat` (supports batch `chats[]`), `label_message`, live appstate label sync (`LabelEdit` / `LabelAssociationChat` / `LabelAssociationMessage`), and `wa_chat(label=...)` browsing & export filtering.
- **Status media download, delete & privacy (`wa_media`, `wa_manage`, `wa_send`):** Download synced Status photos/videos via `wa_media(chat="status", message_id=...)` (with inline image previews and firewall checks), delete own posted Statuses via `status_delete` (or `wa_send(chat="status", delete_message_id=...)`), and inspect Status visibility via `status_privacy`. Business Template header images now also render inline in `wa_media`.
- **Contact QR & Business links (`wa_manage`):** Generate or reset your own `wa.me/qr/...` link (`contact_qr_link`) and resolve incoming `wa.me/qr/...` or `wa.me/message/...` short links (`resolve_link`).

### Account, Channel, Community & Export Polish
- **Global disappearing default, Channels & Communities (`wa_manage`):** Added `default_disappearing` (new-chat timer default), `channel_info`, `channel_mark_viewed`, `group_member_add_mode`, and `community_participants`.
- **Complete real-time appstate sync:** Added live handlers for `MarkChatAsRead`, `DeleteForMe`, `BusinessName`, and Label events so phone-side changes stay immediately in sync with SQLite.
- **Richer filtered exports (`wa_chat` & `waconnect export`):** Filter exports by `starred_only` (`--starred`), `msg_type` (`--type`), or `label`, and include `starred` (`★`) and `receipt_status` (`[delivered]`/`[read]`/`[played]`) across Markdown, TXT, CSV, JSON, and JSONL outputs.

## [v0.9.0] — Business Templates, Interactive Buttons, Chat Cleanup, Batch Actions, Rich Filters & Quota Visibility

### Business Messages & Sync
- **Business template & interactive message parsing:** Full ingestion for `TemplateMessage` (hydrated & four-row templates with image/video/document headers and quick-reply/URL/call buttons), `InteractiveMessage` (NativeFlow JSON buttons, Carousels, Shop/Collection cards), `ButtonsMessage`, `ListMessage`, interactive replies, `LiveLocationMessage`, `EventMessage`, `ProductMessage`, `OrderMessage`, and `HighlyStructuredMessage` — fixing blank/0-message business chats.
- **Extra message unwrapping & chat metadata sync:** Unwraps `DeviceSentMessage`, `AssociatedChildMessage`, `GroupMentionedMessage`, `LottieStickerMessage`, and `BotInvokeMessage`; syncs `pinned`, `muted_until`, `is_business`, and `marked_as_unread` from WhatsApp history sync and real-time appstate events.

### Chat Cleanup, Profiles, Presence & Batch Control
- **Delete & clear chats (`wa_manage`):** Added native WhatsApp `delete_chat` and `clear_chat` (with optional `delete_media=true`) syncing via appstate and cleaning local SQLite.
- **Business profile, user About & presence (`wa_manage`):** Added `user_info` / `business_profile` (verified brand name, category, address, email, website, hours, and user About/bio — with automatic `business_name` backfill), `presence` (online/last-seen lookup), and `set_push_name` (update own WhatsApp display name).
- **Batch actions (`wa_manage`):** Pass `chats[]` (up to 25 chats per call) for bulk `mark_read`, `mark_unread`, `archive`, `unarchive`, `mute`, `unmute`, `pin`, `unpin`, `delete_chat`, `clear_chat`, `block_contact`, `unblock_contact`, `user_info`, `business_profile`, and `profile_pic` (while still enforcing the privacy firewall per chat).

### Messaging, Receipts & Filters
- **Interactive button clicks & group `@mentions` (`wa_send`):** Click business quick-reply/list/button menus via `button_id`/`button_text` (e.g. "Stop promotions") and attach native group `@mentions` via `mentions[]` on text and media sends.
- **Delivery/read receipts & star state:** Track outgoing `sent`/`delivered`/`read`/`played` receipts and message star state (`★`) in SQLite schema v8 and render them inline in `wa_chat`.
- **Rich browse & search filters:** Added `unread_only` (including 0-message unread chats), `archived`, `muted_only`, `pinned_only`, `business_only`, `include_empty`, and `offset` pagination to `wa_chat`; added `starred_only`, `from_me`, and `msg_type="template"|"event"` to `wa_search`.
- **Configurable rate limits & CLI parity:** Added `WACONNECT_SEND_DELAY_MS`, `WACONNECT_MAX_SENDS_PER_HOUR`, `waconnect serve --send-delay / --max-sends-per-hour`, live `rate_limit` quota in `whatsapp://status` / `wa_brief`, and `waconnect schedule add` CLI subcommand.

## [v0.8.1] — Multi-Profile Daemon Isolation, Stable Ports & Self-Healing Stdio

### Multi-Account Profile Isolation
- **Daemon ownership checks (`/healthz`):** Each daemon now reports its `data_dir` on `/healthz`, preventing named profiles (`--profile <name>`) from hijacking or colliding with the `default` daemon on `127.0.0.1:18742`.
- **Stable per-profile ports:** Named profiles automatically receive deterministic loopback ports (`18743–19742`) while `default` stays on `18742`, so both `stdio` and HTTP MCP clients keep working across restarts and reboots.
- **Self-healing `stdio` proxy:** `waconnect stdio --profile <name>` automatically starts or recovers the matching profile daemon when stopped or when stale `daemon.json` points to a reassigned port.
- **Safer CLI commands:** `status`, `events`, `stop`, and `profiles` verify profile ownership before reporting state or signaling a daemon.

### Docs
- Added autoplaying dual light/dark 6-scene walkthrough GIFs and in-place upgrade instructions to `README.md`.

## [v0.8.0] — Privacy Settings, Profile Photo, Auto-Reply Rules & Homebrew/Scoop

### New Capabilities
- **Local auto-reply rules:** Manage keyword- and chat-scoped auto-reply rules with per-chat cooldowns via `wa_manage` (`autoreply_list`, `autoreply_add`, `autoreply_toggle`, `autoreply_delete`) and `waconnect autoreply`.
- **Account privacy & profile controls:** Inspect and update WhatsApp privacy settings (`privacy_get`, `privacy_set`), update profile photo (`set_profile_photo`), and mark voice notes as played (`mark_played`).
- **Homebrew & Scoop packaging:** Added `packaging/homebrew/waconnect.rb`, `packaging/scoop/waconnect.json`, and automated release manifest rendering in CI.

### Docs & Visuals
- Added social preview / Open Graph banner and updated tool diagrams, `README.md`, `llms.txt`, and `SKILL.md`.

## [v0.7.0] — Multi-Account Profiles, Channels, Statuses, Schedules, SSE/Webhooks & 18 Agents

### New Capabilities
- **Multi-account profiles:** Run multiple isolated WhatsApp accounts side by side via `--profile <name>`, `WACONNECT_PROFILE`, and `waconnect profiles`.
- **18 supported AI agents:** Added auto-wiring for 10 additional MCP hosts (`windsurf`, `opencode`, `zed`, `cline`, `kiro`, `trae`, `roo-code`, `amp`, `goose`, `lmstudio`) alongside Claude Code, Antigravity, Cursor, Claude Desktop, Codex, Gemini CLI, VS Code, and OpenClaw.
- **Scheduled sends, SSE & HMAC webhooks:** Schedule future messages (`wa_send` + `waconnect schedule`), stream real-time events over local SSE (`waconnect events` / `/events`), and push HMAC-signed webhooks (`--webhook-url`).
- **Local voice-note transcription:** `wa_media(transcribe=true)` transcribes audio locally via Whisper (`mlx_whisper` / `whisper` / `WACONNECT_TRANSCRIBE_CMD`) and indexes transcripts into SQLite FTS5.
- **WhatsApp Channels & Statuses:** Browse, follow, mute, react, create, and post to Newsletters/Channels and Stories/Statuses.
- **Deep history backfill:** Fetch older chat history on demand with `wa_chat(fetch_older=true)`.
- **Full messaging & admin surface:** Added message forwarding, contact cards, stickers, view-once media, poll voting, group join requests/approval, community subgroup linking, blocklist, About updates, and incoming call rejection.

### Docs & Visuals
- Refreshed `README.md`, `llms.txt`, `SKILL.md`, dual-theme SVG diagrams, and Apple M4 benchmarks for v0.7.0.

## [v0.6.2] — Security Hardening, SHA-256 Verification & Live Sync Fixes

### Security
- **SHA-256 installer verification:** Both `install.sh` (macOS/Linux) and `install.ps1` (Windows) verify `checksums.txt` before extracting prebuilt binaries.
- **IPv6 Host-header hardening:** Closed a loopback Host-header rebinding bypass (`[::1].evil.com`), enforced regular-file upload checks, and added a 64 MiB media download cap.
- **Atomic writes:** Tokens, daemon metadata, Codex TOML config, and chat exports write atomically via temp-file rename.

### Fixes
- **Richer live sync:** Sync live message edits (including media captions), revokes/deletes (refreshing latest chat preview), read receipts, group updates, nested message wrappers, and Polls V1–V6.
- **MCP & daemon reliability:** Added reaction removal (`unreact`), GPS coordinate bounds validation, HTTP write/idle timeouts, and automatic stale PID cleanup on `waconnect stop`.

### Docs
- Redesigned `README.md` with dual light/dark architecture diagrams, hero artwork, and `waconnect` vector brand mark.

## [v0.6.1] — CLI-Only Firewall Unblock, Antigravity 2.0 Wiring & Quote-Reply Fixes

### Security & Privacy
- **CLI-only firewall unblock:** Locked `wa_firewall(action="unblock")` to the local terminal (`waconnect firewall list | block | unblock`) so AI agents can never unhide blocked chats on their own.
- **Env-based token wiring:** Pass `WACONNECT_TOKEN` via environment variables instead of CLI arguments so tokens stay out of process listings.

### Features & Fixes
- **Antigravity 2.0 support:** Automatically detect and configure `~/.gemini/config/mcp_config.json` (with fallback to legacy `~/.gemini/antigravity/mcp_config.json`).
- **Accurate send rate-limiting:** Record send timestamps only after WhatsApp accepts a message so failed sends don't consume the send budget.
- **Reactions & quote-replies:** Resolve original target senders for reactions and attach quote-reply context to media sends with atomic cached downloads.
- **Group sender & export fidelity:** Resolve group sender display names in memory, handle redacted placeholders cleanly, and sync external firewall updates.

## [v0.6.0] — Complete WhatsApp MCP: Export, Media Upload/Download, Polls, Locations, Edit/Delete & Group Admin

- Packed full WhatsApp capabilities into 8 compact polymorphic tools (4 in `read_only`, `4,393 B` `tools/list`).
- Added zero-bloat streaming export (`md`/`json`/`jsonl`/`csv`/`txt` via `wa_chat` and `waconnect export`).
- Added `wa_media` decryption/download with inline image previews, full `wa_send` (media uploads, locations, polls, reactions, edit, delete), and `wa_manage` (read/unread, archive, mute, pin, star, disappearing timers, typing, profile pics, `check_whatsapp`, and group management).

## [v0.5.0] — Reference-Grade MCP Ergonomics, Sub-µs Fuzzy Resolution & OWASP Guardrails

- Explicit compact tool schemas (`2,443 B` `tools/list`), `181 ns` pre-built fuzzy/typo directory index, multi-chat batch reads (`chats[]`), inline quoted reply previews, porter-stemmed + `media_filename` FTS5 search, `whatsapp://chat/{chat}` resource template, and 3 workflow prompts (`catch_up`, `chat_digest`, `draft_reply`).
- Added self-correcting `isError` guidance, OWASP `<whatsapp_messages>` untrusted-data boundary, `12 KB` payload cap, async WhatsApp startup dial, direct `claude-code` wiring, and a 12-scenario agent eval suite.

## [v0.4.0] — Ultra-Compact LLM Payloads, Full Contact Sync & Prebuilt Binaries

- Stripped `outputSchema` and duplicate JSON (`4.4x` smaller `tools/list`, `33.7x` smaller `wa_brief`), synced full WhatsApp contact store + chat names, added 401 stdio token refresh & daemon auto-upgrade, and shipped prebuilt static binaries.
