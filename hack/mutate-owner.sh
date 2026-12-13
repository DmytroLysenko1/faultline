#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
if [ $# -ne 2 ]; then
	echo "usage: hack/mutate-owner.sh <slice> <base>" >&2
	exit 2
fi
slice=$1
base=$2
cd "$(git rev-parse --show-toplevel)"
packages=$(owner_packages "$base")
out=$(slice_dir "$slice")/mutate-owner.out
mkdir -p "$(dirname "$out")"
allow=$(allow_file mutateowner)
status=0
{
	tree_header "$base"
	[ -n "$packages" ] || echo "# no owner package touched since $base"
	for pkg in $packages; do
		echo "# package $pkg"
		got=0
		run_tool mutateowner ${allow:+-allow "$allow"} "$pkg" || got=$?
		echo "# exit $got"
		status=$((got > status ? got : status))
	done
} >"$out"
cat "$out"
exit "$status"
