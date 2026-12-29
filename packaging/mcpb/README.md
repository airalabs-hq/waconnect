# Claude Desktop Extension (`.mcpb` / `.dxt`) Bundle

This directory contains the Anthropic Desktop Extension manifest ([`manifest.json`](./manifest.json)) for packaging `waconnect` as a one-click `.mcpb` bundle for Claude Desktop on macOS, Windows, and Linux.

## Build a local `.mcpb` bundle

1. Place the platform binary (`waconnect` on macOS/Linux or `waconnect.exe` on Windows) next to `manifest.json` inside a clean staging directory:

```bash
mkdir -p dist/mcpb
cp packaging/mcpb/manifest.json dist/mcpb/
cp "$(which waconnect)" dist/mcpb/waconnect
```

2. Pack with the official MCPB CLI (or zip):

```bash
npx @anthropic-ai/mcpb pack dist/mcpb dist/waconnect.mcpb
```

3. Double-click `dist/waconnect.mcpb` (or drag it into **Claude Desktop → Settings → Extensions**) to install.

> **Prefer automatic multi-client wiring?** Run `waconnect connect` to configure Claude Desktop, Claude Code, Cursor, Antigravity, Codex, OpenCode, VS Code, Windsurf, Zed, Cline, and more in one command.
