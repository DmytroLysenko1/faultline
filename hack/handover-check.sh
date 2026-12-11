#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
if [ $# -ne 2 ]; then
	echo "usage: hack/handover-check.sh <slice> <base>" >&2
	exit 2
fi
slice=$1
base=$2
cd "$(git rev-parse --show-toplevel)"
dir=$(slice_dir "$slice")
header=$(tree_header "$base")
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
status=0

fail() {
	echo "$*"
	status=1
}

fresh() {
	local file=$dir/$1
	if [ ! -f "$file" ]; then
		fail "missing: $file"
		return 1
	fi
	[ "$(head -n 1 "$file")" = "$header" ] || fail "stale: $file (want $header)"
}

unanswered() {
	grep -vE '^(#|[[:space:]]*$)' "$dir/dup-sweep.out" | grep -vE ' → (merged|differs: .*[^[:space:]].*)$' || true
}

rebaseEveryCommit() {
	git clone -q --shared --no-checkout . "$scratch/repo"
	git -C "$scratch/repo" checkout -q --detach "$(git rev-parse HEAD)"
	(cd "$scratch/repo" && git rebase -q -x 'go build ./... && go vet ./...' "$base")
}

if fresh dup-sweep.out; then
	while IFS= read -r line; do
		fail "unanswered dup-sweep line: $line"
	done < <(unanswered)
fi
if fresh mutate-owner.out; then
	owners=$(owner_packages "$base") || fail "placement -owners: a touched owner package has no row in $placement_map"
	[ "$(sed -n 's/^# package //p' "$dir/mutate-owner.out")" = "$owners" ] ||
		fail "mutate-owner.out: its packages are not the owners touched since $base"
	if grep -qE '^# exit [1-9]' "$dir/mutate-owner.out"; then
		fail "mutate-owner.out: findings"
	fi
fi
if fresh checklist.out; then
	run_tool placement -map "$placement_map" -checklist "$dir/checklist.out" . || fail "placement -checklist: findings"
fi
run_tool required-tests.sh . || fail "hack/required-tests.sh: failed"
rebaseEveryCommit || fail "a commit after $base does not build or vet"
exit "$status"
