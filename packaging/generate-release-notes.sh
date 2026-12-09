#!/usr/bin/env sh
# Generates structured GitHub Release notes (and optional release title) for a git tag.
# Priority:
#   1. Curated section in CHANGELOG.md matching `## [<tag>]` / `## [<ver>]` / `## <tag>`
#   2. Auto-categorized Conventional Commit summary since the previous tag
#
# Usage:
#   sh ./packaging/generate-release-notes.sh <tag> <owner/repo> <notes-out> [title-out]
set -eu

if [ "$#" -lt 3 ] || [ "$#" -gt 4 ]; then
  echo "usage: $0 <tag> <owner/repo> <notes-out> [title-out]" >&2
  exit 2
fi

TAG="$1"
VER="${TAG#v}"
REPO="$2"
OUT="$3"
TITLE_OUT="${4:-}"

PREV_TAG="$(git describe --tags --abbrev=0 "${TAG}^" 2>/dev/null || true)"

mkdir -p "$(dirname "$OUT")"
TITLE="$TAG"

extract_from_changelog() {
  [ -f "CHANGELOG.md" ] || return 1
  awk -v tag="$TAG" -v ver="$VER" '
    BEGIN { found = 0; printed = 0 }
    /^## / {
      if (found) { exit }
      line = $0
      sub(/^##[[:space:]]+/, "", line)
      if (index(line, "[" tag "]") == 1 || index(line, "[" ver "]") == 1 ||
          line == tag || line == ver ||
          index(line, tag " ") == 1 || index(line, ver " ") == 1) {
        found = 1
        next
      }
    }
    found { print; printed = 1 }
    END { if (!found || !printed) exit 1 }
  ' CHANGELOG.md
}

extract_title_from_changelog() {
  [ -f "CHANGELOG.md" ] || return 1
  awk -v tag="$TAG" -v ver="$VER" '
    BEGIN { found = 0 }
    /^## / {
      line = $0
      sub(/^##[[:space:]]+/, "", line)
      if (index(line, "[" tag "]") == 1 || index(line, "[" ver "]") == 1 ||
          line == tag || line == ver ||
          index(line, tag " ") == 1 || index(line, ver " ") == 1) {
        sub(/^\[/, "", line)
        sub(/\]/, "", line)
        if (index(line, "v") != 1) { line = "v" line }
        print line
        found = 1
        exit
      }
    }
    END { if (!found) exit 1 }
  ' CHANGELOG.md
}

generate_from_git() {
  if [ -n "$PREV_TAG" ]; then
    RANGE="${PREV_TAG}..${TAG}"
  else
    RANGE="${TAG}"
  fi

  git log --no-merges --format="%h%x09%s" "$RANGE" | awk -F'\t' '
    function push(cat, item) {
      n[cat]++
      items[cat, n[cat]] = item
    }
    function format_subject(subj,    kind, scope, rest, colon, lp, rp, first) {
      colon = index(subj, ":")
      if (colon > 1 && colon <= 24) {
        prefix = substr(subj, 1, colon - 1)
        rest = substr(subj, colon + 1)
        sub(/^[[:space:]]+/, "", rest)
        lp = index(prefix, "(")
        rp = index(prefix, ")")
        scope = ""
        if (lp > 0 && rp > lp) {
          scope = substr(prefix, lp + 1, rp - lp - 1)
        }
        if (length(rest) > 0) {
          first = toupper(substr(rest, 1, 1))
          rest = first substr(rest, 2)
        }
        if (scope != "") {
          return "**" scope ":** " rest
        }
        return rest
      }
      return subj
    }
    {
      sha = $1
      subj = $2
      if (subj == "") next
      low = tolower(subj)
      line = "- " format_subject(subj) " (`" sha "`)"
      if (low ~ /^security(\([^)]*\))?!?:/) {
        push("security", line)
      } else if (low ~ /^feat(\([^)]*\))?!?:/) {
        push("feat", line)
      } else if (low ~ /^(fix|perf|refactor)(\([^)]*\))?!?:/) {
        push("fix", line)
      } else if (low ~ /^(docs|design)(\([^)]*\))?!?:/) {
        push("docs", line)
      } else {
        push("other", line)
      }
    }
    function emit(cat, heading,    i) {
      if (n[cat] > 0) {
        if (emitted > 0) print ""
        print "### " heading
        for (i = 1; i <= n[cat]; i++) print items[cat, i]
        emitted++
      }
    }
    END {
      emitted = 0
      emit("security", "Security")
      emit("feat", "Features")
      emit("fix", "Fixes & Improvements")
      emit("docs", "Docs & Assets")
      emit("other", "Maintenance")
      if (emitted == 0) {
        print "- Maintenance release."
      }
    }
  '
}

if BODY="$(extract_from_changelog)"; then
  printf '%s\n' "$BODY" | awk '
    { lines[NR] = $0 }
    END {
      start = 1; while (start <= NR && lines[start] ~ /^[[:space:]]*$/) start++
      end = NR; while (end >= start && lines[end] ~ /^[[:space:]]*$/) end--
      for (i = start; i <= end; i++) print lines[i]
    }
  ' > "$OUT"
  if T="$(extract_title_from_changelog)"; then
    TITLE="$T"
  fi
else
  generate_from_git > "$OUT"
fi

if [ -n "$PREV_TAG" ]; then
  if ! grep -q "Full Changelog" "$OUT"; then
    printf '\n**Full Changelog**: https://github.com/%s/compare/%s...%s\n' "$REPO" "$PREV_TAG" "$TAG" >> "$OUT"
  fi
fi

if [ -n "$TITLE_OUT" ]; then
  mkdir -p "$(dirname "$TITLE_OUT")"
  printf '%s\n' "$TITLE" > "$TITLE_OUT"
fi
