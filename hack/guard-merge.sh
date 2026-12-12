#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 5 ]; then
	echo "usage: hack/guard-merge.sh <pr-number> <head-sha> <mergeable> <base-ref> <base-sha>" >&2
	exit 2
fi
number=$1
head=$2
mergeable=$3
base_ref=$4
base_sha=$5
ref=refs/pull/$number/merge
local_ref=refs/guard/merge
local_base=refs/guard/base
fetch() {
	local failure
	if ! failure=$(git fetch -q --no-tags origin "+$1:$2" 2>&1); then
		echo "guard-merge: fetch of $1 failed: $failure" >&2
		exit 2
	fi
}
if [ "$mergeable" = false ]; then
	echo "guard-merge: GitHub reports pull request $number unmergeable; update the branch from $base_ref so the judge sees what merges" >&2
	exit 2
fi
fetch "refs/heads/$base_ref" "$local_base"
fetch "$ref" "$local_ref"
tip=$(git rev-parse --verify "$local_base^{commit}")
if ! git merge-base --is-ancestor "$base_sha" "$tip" 2>/dev/null; then
	echo "guard-merge: the event base $base_sha is not on $base_ref at $tip; the base branch was rewritten, re-run the check" >&2
	exit 2
fi
if ! merged=$(git rev-parse --verify --quiet "$local_ref^2"); then
	echo "guard-merge: $ref is not a merge commit; re-run the check" >&2
	exit 2
fi
if [ "$merged" != "$(git rev-parse --verify --quiet "$head^{commit}")" ]; then
	echo "guard-merge: $ref merges $merged, not the head $head; GitHub has not recomputed it, re-run the check" >&2
	exit 2
fi
merged_onto=$(git rev-parse --verify "$local_ref^1")
if [ "$merged_onto" = "$tip" ]; then
	git rev-parse "$local_ref"
	exit 0
fi
if git merge-base --is-ancestor "$merged_onto" "$tip"; then
	echo "guard-merge: $base_ref moved to $tip after GitHub merged $ref onto $merged_onto; update the branch" >&2
	exit 2
fi
echo "guard-merge: $ref merges onto $merged_onto, which is not on $base_ref at $tip (a retarget or a foreign merge); update the branch" >&2
exit 2
