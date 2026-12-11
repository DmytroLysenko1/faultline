#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 1 ]; then
	echo "usage: GOLANGCI_LINT=<golangci-lint binary> hack/nolint-golden.sh <corpus dir>" >&2
	exit 2
fi
corpus=$(cd "$1" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$corpus/corpus.go" "$corpus/golangci.yml" "$work/"
printf 'module nolint\n\ngo 1.27\n' >"$work/go.mod"
status=0
(cd "$work" && "$GOLANGCI_LINT" run --config golangci.yml --max-same-issues 0 --max-issues-per-linter 0 \
	--output.text.print-issued-lines=false --output.text.colors=false --show-stats=false ./...) >"$work/golden" || status=$?
if [ "$status" -gt 1 ]; then
	echo "nolint-golden: $GOLANGCI_LINT exited $status" >&2
	exit "$status"
fi
mv "$work/golden" "$corpus/golangci.golden"
