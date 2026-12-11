#!/usr/bin/env bash
set -uo pipefail
repo=$1
base=$2
anchor=$3
head=$4
bin=$5
tree=$(mktemp -d)
trap 'rm -rf "$tree"' EXIT
git -C "$repo" archive "$anchor" | tar -x -C "$tree"
IFS=$'\n' read -r -d '' -a tools < "$(cd "$(dirname "$0")" && pwd)/tools.list"
status=0
for tool in "${tools[@]}"; do
	allow=$("$bin/$tool" -allow-name)
	if [ -n "$(git -C "$repo" ls-tree -d "$base" "hack/$tool")" ]; then
		continue
	fi
	arguments=(-exact -allow "$tree/hack/$allow")
	if [ "$tool" = placement ]; then
		git -C "$repo" show "$head:$("$bin/placement" -map-name)" > "$tree/head-placement.map"
		arguments+=(-map "$tree/head-placement.map")
	fi
	got=0
	output=$(cd "$tree" && "$bin/$tool" "${arguments[@]}" . 2>&1) || got=$?
	echo "$tool over C1 with C1 $allow: exit $got"
	[ "$got" = 0 ] || { status=1; printf '%s\n' "$output"; }
done
exit $status
