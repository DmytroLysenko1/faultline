#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
root=$(cd "$here/.." && pwd)
revision=${1:-HEAD}
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
guard_archive "$root" "$revision" "$scratch"
if ! output=$(cd "$scratch" && go test -trimpath ./hack/... 2>&1); then
	grep -v '^ok ' <<<"$output"
	echo "probe MISMATCH: go test ./hack/... fails on git archive $revision, go's output is above"
	exit 1
fi
echo "go test ./hack/... passes on git archive $revision"
