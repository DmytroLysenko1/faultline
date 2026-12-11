#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

missing_detectors() {
	local makefile=$1
	local plan
	plan=$(make -C "$root" -f "$makefile" -n verify-static CHANGE_BASE=HEAD)
	while read -r tool; do
		grep -q "go run ./hack/$tool -allow" <<<"$plan" || echo "$tool"
	done <"$root/hack/tools.list"
}

missing=$(missing_detectors "$root/Makefile")
if [ -n "$missing" ]; then
	echo "verify-static does not run: $missing"
	exit 1
fi

definition="GUARD_TARGETS := \$(shell cat hack/tools.list)"
grep -vF "$definition" "$root/Makefile" >"$scratch/Makefile"
printf '%s\n' "$definition" >>"$scratch/Makefile"
if [ -z "$(missing_detectors "$scratch/Makefile")" ]; then
	echo "probe MISMATCH: a late GUARD_TARGETS definition went unnoticed"
	exit 1
fi
echo "verify-static runs every tools.list detector"
