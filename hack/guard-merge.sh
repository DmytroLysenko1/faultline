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
if [ "$mergeable" = false ]; then
	echo "guard-merge: GitHub reports pull request $number unmergeable onto $base_ref; rebase onto ${base_sha:0:7}" >&2
	exit 2
fi
if ! failure=$(git fetch -q --no-tags origin "+refs/heads/$base_ref:$local_base" "+$ref:$local_ref" 2>&1); then
	echo "guard-merge: fetch of refs/heads/$base_ref and $ref failed: $failure" >&2
	exit 2
fi
tip=$(git rev-parse --verify "$local_base^{commit}")
if ! merged=$(git rev-parse --verify --quiet "$local_ref^2"); then
	echo "guard-merge: $ref is not a merge commit; re-run the check" >&2
	exit 2
fi
if [ "$merged" != "$(git rev-parse --verify --quiet "$head^{commit}")" ]; then
	echo "guard-merge: $ref merges $merged, not the head $head; GitHub has not recomputed it, re-run the check" >&2
	exit 2
fi
merged_onto=$(git rev-parse --verify "$local_ref^1")
if [ "$base_sha" != "$tip" ] || [ "$merged_onto" != "$tip" ]; then
	echo "guard-merge: the base moved; rebase onto ${tip:0:7} (event base $base_sha, $base_ref at $tip, $ref merges onto $merged_onto)" >&2
	exit 2
fi
git rev-parse "$local_ref"
