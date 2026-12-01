#!/usr/bin/env sh
# waconnect zero-friction installer (macOS / Linux)
# Installs a single static binary to ~/.local/bin/waconnect (no sudo, no Python/Node/Docker/CGO).
set -eu

REPO="${WACONNECT_REPO:-airalabs-hq/waconnect}"
INSTALL_DIR="${WACONNECT_INSTALL_DIR:-$HOME/.local/bin}"
BIN_NAME="waconnect"

mkdir -p "$INSTALL_DIR"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *) echo "Unsupported architecture: $ARCH" >&2; exit 1 ;;
esac

# 1. If executed inside a local checkout, build directly from source.
if [ -f "./go.mod" ] && [ -f "./cmd/waconnect/main.go" ] && command -v go >/dev/null 2>&1; then
  echo "Building $BIN_NAME from local checkout (CGO_ENABLED=0)..."
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$INSTALL_DIR/$BIN_NAME" ./cmd/waconnect
  chmod +x "$INSTALL_DIR/$BIN_NAME"
  echo "Installed: $INSTALL_DIR/$BIN_NAME"
  exit 0
fi

# 2. Try downloading the latest prebuilt GitHub Release binary first.
ASSET="${BIN_NAME}_${OS}_${ARCH}.tar.gz"
RELEASE_URL="https://github.com/${REPO}/releases/latest/download/${ASSET}"
TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

if command -v curl >/dev/null 2>&1; then
  if curl -fsSL "$RELEASE_URL" -o "$TMPDIR/$ASSET" 2>/dev/null; then
    tar -xzf "$TMPDIR/$ASSET" -C "$TMPDIR"
    if [ -f "$TMPDIR/$BIN_NAME" ]; then
      mv "$TMPDIR/$BIN_NAME" "$INSTALL_DIR/$BIN_NAME"
      chmod +x "$INSTALL_DIR/$BIN_NAME"
      echo "Installed prebuilt binary: $INSTALL_DIR/$BIN_NAME"
      exit 0
    fi
  fi
fi

# 3. Fallback: build pure-Go binary from GitHub source (zero CGO required).
if ! command -v go >/dev/null 2>&1; then
  echo "No prebuilt release found for ${OS}/${ARCH} and 'go' is not installed." >&2
  echo "Install Go (e.g. 'brew install go') or publish a release at https://github.com/${REPO}/releases." >&2
  exit 1
fi

echo "Building $BIN_NAME from https://github.com/${REPO} (pure Go, CGO_ENABLED=0)..."
if command -v git >/dev/null 2>&1; then
  git clone --depth 1 "https://github.com/${REPO}.git" "$TMPDIR/src" >/dev/null 2>&1
  (cd "$TMPDIR/src" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$INSTALL_DIR/$BIN_NAME" ./cmd/waconnect)
else
  GOBIN="$INSTALL_DIR" CGO_ENABLED=0 go install "github.com/${REPO}/cmd/waconnect@latest"
fi
chmod +x "$INSTALL_DIR/$BIN_NAME"
echo "Installed: $INSTALL_DIR/$BIN_NAME"

case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *) echo "Note: add $INSTALL_DIR to your PATH (or invoke $INSTALL_DIR/$BIN_NAME directly)." ;;
esac
