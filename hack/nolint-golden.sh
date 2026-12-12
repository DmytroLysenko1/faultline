#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
if [ "$#" -ne 3 ]; then
	echo "usage: hack/nolint-golden.sh <golangci-lint binary> <pinned version> <corpus dir>" >&2
	exit 2
fi
linter=$1
pinned=$2
corpus=$(cd "$3" && pwd)
reported=$("$linter" version)
if [[ "$reported" != *"version ${pinned#v} "* ]]; then
	echo "nolint-golden: $linter is not golangci-lint $pinned: $reported" >&2
	exit 2
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$corpus/corpus.go" "$corpus/golangci.yml" "$work/"
printf 'module nolint\n\ngo 1.27\n' >"$work/go.mod"
status=0
(cd "$work" && "$linter" run --config golangci.yml --max-same-issues 0 --max-issues-per-linter 0 \
	--output.text.print-issued-lines=false --output.text.colors=false --show-stats=false "$every_package") >"$work/golden" || status=$?
if [ "$status" -gt 1 ]; then
	echo "nolint-golden: $linter run exited $status, its own message is above" >&2
	exit "$status"
fi
mv "$work/golden" "$corpus/golangci.golden"
