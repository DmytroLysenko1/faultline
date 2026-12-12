#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
root=$(cd "$here/.." && pwd)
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

mkdir "$scratch/broken"
guard_archive "$root" HEAD "$scratch/broken"
cp "$root/Makefile" "$scratch/broken/Makefile"
printf 'broken directive\n' >>"$scratch/broken/go.mod"
for target in verify test test-race vuln; do
	got=0
	output=$(make -C "$scratch/broken" "$target" 2>&1) || got=$?
	if [ "$got" = 0 ] || ! grep -q "go.mod:[0-9]*: unknown directive: broken" <<<"$output"; then
		echo "probe MISMATCH: make $target with a broken go.mod: rc $got, want go's parse error"
		printf '%s\n' "$output"
		exit 1
	fi
done
echo "verify-static runs every tools.list detector; make verify, test, test-race and vuln fail with go's error on a broken go.mod"
