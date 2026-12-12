#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -gt 3 ]; then
	echo "usage: hack/allowgrowth-pr.sh <base> [head] [judge-ref]" >&2
	exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
base=$(change_base "${1:-}" allowgrowth-pr) || exit 2
head=${2:-HEAD}
judge_ref=${3:-$head}
if [ "$#" -lt 3 ] && [ -n "$(git ls-tree -d "$base" hack/allowgrowth)" ]; then
	judge_ref=$base
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git archive "$judge_ref" | tar -x -C "$work"
(cd "$work" && go build -o "$work/allowgrowth.bin" ./hack/allowgrowth)
echo "allowgrowth: judge built from $judge_ref"
"$work/allowgrowth.bin" -pr -repo . -base "$base" -head "$head"
