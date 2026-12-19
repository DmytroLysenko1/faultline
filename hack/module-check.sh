#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
allow="$here/modules.allow"
base=$(change_base "${1:-}" module-check)

direct_requires() {
	awk '
		/^require \(/ { inside = 1; next }
		inside && /^\)/ { inside = 0; next }
		inside && $1 !~ /^\/\// && !/\/\/ indirect/ && NF >= 2 { print $1; next }
		!inside && $1 == "require" && !/\/\/ indirect/ && NF >= 3 { print $2 }
	' | sort -u
}

before=""
if git cat-file -e "$base:go.mod" 2>/dev/null; then
	before="$(git show "$base:go.mod" | direct_requires)"
fi
after="$(direct_requires <"$here/../go.mod")"
listed="$(sed -E 's/ — .*//' "$allow" | sort -u)"
added="$(comm -13 <(printf '%s\n' "$before") <(printf '%s\n' "$after"))"
unlisted="$(comm -23 <(printf '%s\n' "$added") <(printf '%s\n' "$listed"))"
if [ -n "$unlisted" ]; then
	echo "go.mod gained a direct module since $base that is not approved:"
	printf '  %s\n' "$unlisted"
	echo "stdlib or an approved module first; to accept it add '<module> — <reason>' to hack/modules.allow"
	exit 1
fi
stale="$(comm -13 <(printf '%s\n' "$after") <(printf '%s\n' "$listed"))"
if [ -n "$stale" ]; then
	echo "hack/modules.allow lists modules that go.mod no longer requires directly; delete these lines:"
	printf '  %s\n' "$stale"
	exit 1
fi
