#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -gt 2 ]; then
	echo "usage: hack/c1-check.sh <base> [head]" >&2
	exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
base=$(change_base "${1:-}" c1-check) || exit 2
head=${2:-HEAD}
searched=0
anchor=$(run_tool allowgrowth -anchor -repo . -base "$base" -head "$head") || searched=$?
if [ "$searched" != 0 ]; then
	printf '%s\n' "$anchor"
	exit "$searched"
fi
if [ -z "$anchor" ]; then
	echo "c1-check: no commit in $base..$head touches hack/owner-decisions, no C1 baselines to check"
	exit 0
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
bin=$work/bin
tree=$work/tree
mkdir "$bin" "$tree"
tools=()
while read -r tool; do
	go build -o "$bin/$tool" "./hack/$tool"
	tools+=("$tool")
done <"$here/tools.list"
guard_archive . "$anchor" "$tree"
status=0
for tool in "${tools[@]}"; do
	allow=$("$bin/$tool" -allow-name)
	if [ -n "$(git ls-tree -d "$base" "hack/$tool")" ]; then
		continue
	fi
	if [ ! -e "$tree/hack/$allow" ] && git cat-file -e "$head:hack/$allow" 2>/dev/null; then
		git show "$head:hack/$allow" > "$tree/hack/$allow"
	fi
	arguments=(-exact -allow "$tree/hack/$allow")
	if [ "$tool" = placement ]; then
		git show "$head:$("$bin/placement" -map-name)" > "$tree/head-placement.map"
		arguments+=(-map "$tree/head-placement.map")
	fi
	got=0
	output=$(cd "$tree" && "$bin/$tool" "${arguments[@]}" . 2>&1) || got=$?
	echo "$tool over C1 with C1 $allow: exit $got"
	[ "$got" = 0 ] || { status=1; printf '%s\n' "$output"; }
done
exit $status
