#!/usr/bin/env bash
set -euo pipefail

allow="$(dirname "$0")/clock-twins.allow"
found="$(git ls-files -co --exclude-standard -- '*.go' |
	xargs grep -HE '^func \([A-Za-z]* ?\*?[A-Za-z]+\) Now\(\) time\.Time' |
	sed -E 's/^([^:]+):func \(([A-Za-z]* )?\*?([A-Za-z]+)\).*/\1 \3/' |
	sort)"
reason=' — [^ ]'
unreasoned="$(grep -vE -- "$reason" "$allow" || true)"
listed="$(sed -E 's/ — .*//' "$allow" | sort)"
unlisted="$(comm -23 <(printf '%s\n' "$found") <(printf '%s\n' "$listed"))"
stale="$(comm -13 <(printf '%s\n' "$found") <(printf '%s\n' "$listed"))"
if [ -n "$unreasoned" ]; then
	echo "hack/clock-twins.allow lines without « — <reason>»:"
	printf '  %s\n' "$unreasoned"
fi
if [ -n "$unlisted" ]; then
	echo "a clock outside pkg/clock — use clock.System or a clocktest fake, or justify it in hack/clock-twins.allow:"
	printf '  %s\n' "$unlisted"
fi
if [ -n "$stale" ]; then
	echo "hack/clock-twins.allow lists clocks that no longer exist:"
	printf '  %s\n' "$stale"
fi
[ -z "$unreasoned" ] && [ -z "$unlisted" ] && [ -z "$stale" ]
