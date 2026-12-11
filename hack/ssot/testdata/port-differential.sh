#!/usr/bin/env bash
set -uo pipefail
ssot=$1
tree=$(cd "$2" && pwd -P)
probe=$3
exempt=$(cd "$(dirname "$0")" && pwd)/port-differential.exempt
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(cd "$tree" && "$ssot" .) 2>/dev/null | awk '$1 == "port" {print $2}' | sed 's|.*/||' | sort -u > "$work/ours"
"$probe" "$tree" 2>/dev/null | sed "s|$tree/||g" | grep -v "^noncollection-global" | sed -E 's|^exported-port-named-outside ([^ ]*/)?([^/ ]+)/[^/ ]+\.go ([A-Za-z]+) .*|\2.\3|' | grep -oE '[a-zA-Z0-9]+\.[A-Z][A-Za-z]+' | grep -v '^go\.' | sort -u > "$work/theirs"
awk '{print $1}' "$exempt" | sort -u > "$work/exempt"
comm -23 "$work/theirs" "$work/ours" | comm -23 - "$work/exempt" > "$work/unexplained"
cat "$work/unexplained"
[ ! -s "$work/unexplained" ] && [ -s "$work/theirs" ]
