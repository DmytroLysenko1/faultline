#!/usr/bin/env bash
set -uo pipefail
if [ $# -ne 7 ]; then
	echo "usage: run.sh <repo> <sha> <bin dir> <patch> <bench dir> <package dir> <benchmark>" >&2
	exit 2
fi
repo=$1 sha=$2 bin=$3 patch=$4 bench=$5 pkg=$6 benchmark=$7
small=10
large=110
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/base" "$work/head"
git -C "$repo" archive "$sha" | tar -x -C "$work/base"
git -C "$repo" archive "$sha" | tar -x -C "$work/head"
(cd "$work/head" && git init -q && git apply "$patch") || {
	echo "apply failed"
	exit 2
}
profile() {
	(cd "$work/$1" && go test -run '^$' -bench "^$benchmark\$" -benchtime "$2x" -covermode count \
		-coverprofile "$work/$1-$2.cov" "./$pkg" >"$work/$1-$2.log" 2>&1)
}
status=0
for side in base head; do
	cp "$bench"/*_test.go "$work/$side/$pkg/"
	if ! profile "$side" "$small" || ! profile "$side" "$large"; then
		echo "$side benchmark failed"
		exit 2
	fi
	"$bin/deltacover" -base "$work/base" -head "$work/head" -pkg "$pkg" -tree "$work/$side" -bench "$benchmark" \
		-small "$work/$side-$small.cov" -large "$work/$side-$large.cov" | sed "s|^|$side |"
	[ "${PIPESTATUS[0]}" = 0 ] || status=1
done
exit $status
