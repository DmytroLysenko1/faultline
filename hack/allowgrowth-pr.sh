#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -gt 2 ]; then
	echo "usage: hack/allowgrowth-pr.sh <base> [head]" >&2
	exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
base=$(change_base "${1:-}" allowgrowth-pr) || exit 2
head=${2:-HEAD}
judge_ref=$head
if [ -n "$(git ls-tree -d "$base" hack/allowgrowth)" ]; then
	judge_ref=$base
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/tree"
git archive "$judge_ref" | tar -x -C "$work/tree"
(cd "$work/tree" && go build -o "$work/allowgrowth" ./hack/allowgrowth)
echo "allowgrowth: judge built from $judge_ref"
growth=0
"$work/allowgrowth" -pr -repo . -base "$base" -head "$head" || growth=$?
baselines=0
anchor=$(git log --reverse --format=%H "$base..$head" -- hack/owner-decisions | head -n 1)
if [ -n "$anchor" ]; then
	mkdir "$work/bin"
	while read -r tool; do
		go build -o "$work/bin/$tool" "./hack/$tool"
	done < hack/tools.list
	bash hack/c1-check.sh . "$base" "$anchor" "$head" "$work/bin" || baselines=$?
fi
exit $((growth > baselines ? growth : baselines))
