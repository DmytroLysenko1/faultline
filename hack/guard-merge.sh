#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 3 ]; then
	echo "usage: hack/guard-merge.sh <pr-number> <head-sha> <mergeable>" >&2
	exit 2
fi
number=$1
head=$2
mergeable=$3
ref=refs/pull/$number/merge
local_ref=refs/guard/merge
if [ "$mergeable" = false ]; then
	echo "guard-merge: GitHub reports pull request $number unmergeable; merge or rebase the base branch into it so the judge sees what merges" >&2
	exit 2
fi
if ! git fetch -q --no-tags origin "+$ref:$local_ref"; then
	echo "guard-merge: $ref is absent; GitHub has no merge commit for pull request $number (a conflict, or not computed yet); re-run the check" >&2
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
git rev-parse "$local_ref"
