#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
revision=${1:-HEAD}
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
git -C "$root" archive "$revision" | tar -x -C "$scratch"
if ! output=$(cd "$scratch" && go test -trimpath ./hack/... 2>&1); then
	grep -v '^ok ' <<<"$output"
	echo "probe MISMATCH: go test ./hack/... fails on git archive $revision, go's output is above"
	exit 1
fi
echo "go test ./hack/... passes on git archive $revision"
