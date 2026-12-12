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

failed() {
	local rc=$1
	shift
	fail "$*: exit $rc, its own message is above"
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

buildEveryCommit() {
	git clone -q --shared --no-checkout . "$scratch/repo" || {
		failed $? "git clone of the worktree into scratch"
		return
	}
	git -C "$scratch/repo" checkout -q --detach "$(git rev-parse HEAD)" || {
		failed $? "git checkout of HEAD in the scratch clone"
		return
	}
	buildEach="go build $every_package && go vet $every_package"
	(cd "$scratch/repo" && git rebase -q -x "$buildEach" "$base") ||
		failed $? "git rebase -x '$buildEach' over the commits after $base"
}

if fresh dup-sweep.out; then
	while IFS= read -r line; do
		fail "unanswered dup-sweep line: $line"
	done < <(unanswered)
fi
if fresh mutate-owner.out; then
	owners=$(owner_packages "$base") || failed $? "placement -owners"
	[ "$(sed -n 's/^# package //p' "$dir/mutate-owner.out")" = "$owners" ] ||
		fail "mutate-owner.out: its packages are not the owners touched since $base"
	if grep -qE '^# exit [1-9]' "$dir/mutate-owner.out"; then
		fail "mutate-owner.out: findings"
	fi
fi
if fresh checklist.out; then
	run_tool placement -checklist "$dir/checklist.out" . || failed $? "placement -checklist"
fi
run_tool required-tests.sh . || failed $? "hack/required-tests.sh"
buildEveryCommit
exit "$status"
