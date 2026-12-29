#!/usr/bin/env sh
# waconnect zero-friction installer (macOS / Linux)
# Installs a single static binary to ~/.local/bin/waconnect (no sudo, no Python/Node/Docker/CGO).
set -eu

REPO="${WACONNECT_REPO:-airalabs-hq/waconnect}"
INSTALL_DIR="${WACONNECT_INSTALL_DIR:-$HOME/.local/bin}"
BIN_NAME="waconnect"

mkdir -p "$INSTALL_DIR"
INSTALL_DIR="$(cd "$INSTALL_DIR" && pwd)"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *) echo "Unsupported architecture: $ARCH" >&2; exit 1 ;;
esac

print_path_hint() {
  case ":${PATH}:" in
    *":${INSTALL_DIR}:"*) ;;
    *) echo "Note: add $INSTALL_DIR to your PATH (or invoke $INSTALL_DIR/$BIN_NAME directly)." ;;
  esac
  echo "Upgrading? Run 'waconnect restart --all' for direct-HTTP clients (preserves your WhatsApp session)."
}

WORK_DIR="$(mktemp -d)"
TMP_DEST="$INSTALL_DIR/.${BIN_NAME}.new.$$"
trap 'rm -rf "$WORK_DIR" "$TMP_DEST"' EXIT

# Atomic same-filesystem replace so upgrading works even while waconnect is running
# (avoids Linux ETXTBSY when /tmp and $INSTALL_DIR are on different filesystems).
install_binary_atomic() {
  src="$1"
  cp "$src" "$TMP_DEST"
  chmod +x "$TMP_DEST"
  mv -f "$TMP_DEST" "$INSTALL_DIR/$BIN_NAME"
}

# 1. If executed inside a local checkout, build directly from source.
if [ -f "./go.mod" ] && [ -f "./cmd/waconnect/main.go" ] && command -v go >/dev/null 2>&1; then
  echo "Building $BIN_NAME from local checkout (CGO_ENABLED=0)..."
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/$BIN_NAME" ./cmd/waconnect
  install_binary_atomic "$WORK_DIR/$BIN_NAME"
  echo "Installed: $INSTALL_DIR/$BIN_NAME"
  print_path_hint
  exit 0
fi

# 2. Download the latest prebuilt GitHub Release binary with fail-closed SHA-256 verification.
ASSET="${BIN_NAME}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/latest/download"
RELEASE_URL="${BASE_URL}/${ASSET}"
CHECKSUMS_URL="${BASE_URL}/checksums.txt"

verify_sha256() {
  file="$1"
  expected="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$file" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$file" | awk '{print $1}')"
  else
    echo "Neither sha256sum nor shasum found — refusing unverified binary (set WACONNECT_SKIP_VERIFY=1 to override)." >&2
    return 1
  fi
  [ "$actual" = "$expected" ]
}

if command -v curl >/dev/null 2>&1; then
  if curl -fsSL "$RELEASE_URL" -o "$WORK_DIR/$ASSET" 2>/dev/null; then
    if [ "${WACONNECT_SKIP_VERIFY:-0}" != "1" ]; then
      if ! curl -fsSL "$CHECKSUMS_URL" -o "$WORK_DIR/checksums.txt" 2>/dev/null; then
        echo "Failed to download checksums.txt — aborting install (set WACONNECT_SKIP_VERIFY=1 to override)." >&2
        exit 1
      fi
      EXPECTED_SHA="$(awk -v a="$ASSET" '$2 == a || $2 == ("*" a) {print $1; exit}' "$WORK_DIR/checksums.txt")"
      if [ -z "$EXPECTED_SHA" ]; then
        echo "No checksum entry found for $ASSET in checksums.txt — aborting install." >&2
        exit 1
      fi
      if ! verify_sha256 "$WORK_DIR/$ASSET" "$EXPECTED_SHA"; then
        echo "Checksum mismatch for $ASSET — aborting install." >&2
        exit 1
      fi
    fi
    tar -xzf "$WORK_DIR/$ASSET" -C "$WORK_DIR"
    if [ -f "$WORK_DIR/$BIN_NAME" ]; then
      install_binary_atomic "$WORK_DIR/$BIN_NAME"
      echo "Installed prebuilt binary: $INSTALL_DIR/$BIN_NAME"
      print_path_hint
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
  git clone --depth 1 "https://github.com/${REPO}.git" "$WORK_DIR/src" >/dev/null 2>&1
  (cd "$WORK_DIR/src" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/$BIN_NAME" ./cmd/waconnect)
else
  GOBIN="$WORK_DIR" CGO_ENABLED=0 go install -trimpath -ldflags="-s -w" "github.com/${REPO}/cmd/waconnect@latest"
fi
install_binary_atomic "$WORK_DIR/$BIN_NAME"
echo "Installed: $INSTALL_DIR/$BIN_NAME"
print_path_hint
