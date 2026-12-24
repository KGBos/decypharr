#!/usr/bin/env bash
# Print the release tag for liteflix/VERSION and write its notes.
# Usage: scripts/liteflix-release.sh <kgbos/vX.Y.Z> [notes file]
set -euo pipefail

branch="${1:?usage: $0 <kgbos/vX.Y.Z> [notes file]}"
notes="${2:-/dev/null}"
root="$(cd "$(dirname "$0")/.." && pwd)"

if [[ ! "$branch" =~ ^kgbos/v([0-9]+\.[0-9]+\.[0-9]+)$ ]]; then
  echo "error: $branch is not a kgbos/vX.Y.Z release branch" >&2
  exit 1
fi
base="${BASH_REMATCH[1]}"

number="$(<"$root/liteflix/VERSION")"
if [[ ! "$number" =~ ^[1-9][0-9]*\.(0|[1-9][0-9]*)$ ]]; then
  echo "error: liteflix/VERSION must hold one number like 1.4, not '$number'" >&2
  exit 1
fi

# The notes are the lines under "## <number>", up to the next "## " heading.
# Compared as text: as numbers, 1.1 and 1.10 are equal.
text="$(awk -v n="$number" '
  /^## / { on = ($2 "" == n ""); next }
  on
' "$root/liteflix/CHANGELOG.md")"
if [[ -z "${text//[[:space:]]/}" ]]; then
  echo "error: liteflix/CHANGELOG.md has no notes under '## $number'" >&2
  exit 1
fi

printf '%s\n' "$text" > "$notes"
echo "v${base}-liteflix.${number}"
