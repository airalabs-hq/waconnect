# Contributing to `waconnect`

Contributions, bug reports, and ideas are welcome.

## Development Setup

Requirements: **Go 1.27+** (see [`go.mod`](go.mod)). `waconnect` is strictly pure Go (`CGO_ENABLED=0`) with no external system libraries required to build.

```bash
git clone https://github.com/airalabs-hq/waconnect.git
cd waconnect
make build
make test
```

Useful `Makefile` targets:

- `make build` — build a static `CGO_ENABLED=0` binary
- `make test` — run `go vet` and `CGO_ENABLED=0 go test -count=1 ./...`
- `make test-race` — run the test suite with `-race`
- `make bench` — run MCP & SQLite benchmarks

## Guidelines

- **Keep `CGO_ENABLED=0` working across macOS, Linux, and Windows.** Do not introduce CGO-only dependencies.
- **Keep the MCP tool surface compact.** Prefer extending existing consolidated tools over adding new top-level tools unless strictly necessary.
- **Preserve privacy and safety guarantees.** Never weaken loopback binding, Bearer auth, OTP scrubbing, prompt-injection isolation, or CLI-only firewall unblocking.
- **Add tests** for bug fixes and new behavior, and make sure `make test` and `make test-race` pass before opening a PR.
- **Never commit personal data** (phone numbers, JIDs, tokens, or chat transcripts) in tests or fixtures.

## Pull Requests

1. Fork the repo and branch off `main`.
2. Keep commits focused with clear messages (e.g., `fix(wa): ...`, `feat(mcp): ...`).
3. Open a pull request describing the problem, solution, and how you tested it.

For security issues, see [SECURITY.md](SECURITY.md) instead of opening a public issue or PR.
