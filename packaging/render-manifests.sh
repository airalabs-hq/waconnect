#!/usr/bin/env sh
set -eu

if [ "$#" -ne 3 ]; then
  echo "usage: $0 <version> <checksums.txt> <out-dir>" >&2
  exit 2
fi

VER="${1#v}"
SUMS="$2"
OUT="$3"

if ! printf '%s' "$VER" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$'; then
  echo "invalid semver version: $VER" >&2
  exit 2
fi

sha_for() {
  awk -v f="$1" '$2 == f || $2 == "*" f { print $1; exit }' "$SUMS"
}

DARWIN_ARM64=$(sha_for "waconnect_darwin_arm64.tar.gz")
DARWIN_AMD64=$(sha_for "waconnect_darwin_amd64.tar.gz")
LINUX_ARM64=$(sha_for "waconnect_linux_arm64.tar.gz")
LINUX_AMD64=$(sha_for "waconnect_linux_amd64.tar.gz")
WIN_AMD64=$(sha_for "waconnect_windows_amd64.zip")
WIN_ARM64=$(sha_for "waconnect_windows_arm64.zip")

for h in "$DARWIN_ARM64" "$DARWIN_AMD64" "$LINUX_ARM64" "$LINUX_AMD64" "$WIN_AMD64" "$WIN_ARM64"; do
  if [ -z "$h" ]; then
    echo "missing expected checksum in $SUMS" >&2
    exit 1
  fi
done

mkdir -p "$OUT"

sed \
  -e "s/version \"[^\"]*\"/version \"$VER\"/" \
  -e "s/SHA256_DARWIN_ARM64/$DARWIN_ARM64/" \
  -e "s/SHA256_DARWIN_AMD64/$DARWIN_AMD64/" \
  -e "s/SHA256_LINUX_ARM64/$LINUX_ARM64/" \
  -e "s/SHA256_LINUX_AMD64/$LINUX_AMD64/" \
  packaging/homebrew/waconnect.rb > "$OUT/waconnect.rb"

sed \
  -e "s/\"version\": \"[^\"]*\"/\"version\": \"$VER\"/" \
  -e "s/releases\/download\/v[^\/]*\//releases\/download\/v$VER\//g" \
  -e "s/SHA256_WINDOWS_AMD64/$WIN_AMD64/" \
  -e "s/SHA256_WINDOWS_ARM64/$WIN_ARM64/" \
  packaging/scoop/waconnect.json > "$OUT/waconnect.json"
