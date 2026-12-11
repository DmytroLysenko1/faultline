#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
if [ $# -ne 2 ]; then
	echo "usage: hack/dup-sweep.sh <slice> <base>" >&2
	exit 2
fi
slice=$1
base=$2
cd "$(git rev-parse --show-toplevel)"
out=$(slice_dir "$slice")/dup-sweep.out
mkdir -p "$(dirname "$out")"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

declared() {
	awk -v list="$1" 'BEGIN { while ((getline file < list) > 0) ARGV[ARGC++] = file }
	($1 == "func" || $1 == "type") && $2 !~ /^\(/ {
		name = $2
		sub(/[[(].*/, "", name)
		if (name ~ /^[A-Za-z_][A-Za-z0-9_]*$/ && name !~ /^(main|init)$/ && name !~ /^(Test|Benchmark|Fuzz|Example)([^a-z]|$)/)
			print name "\t" FILENAME
	}' </dev/null
}

goFiles() {
	grep -E '\.go$' | grep -vE '(^|/)testdata/' || true
}

sweepNames() {
	git ls-files -co --exclude-standard | goFiles >"$scratch/all"
	git diff --name-only --diff-filter=d "$base" | goFiles >"$scratch/changed"
	git ls-files -o --exclude-standard | goFiles >>"$scratch/changed"
	[ -s "$scratch/changed" ] || return 0
	declared "$scratch/all" | sort -u >"$scratch/index"
	declared "$scratch/changed" | cut -f1 | sort -u >"$scratch/names"
	awk -F'\t' 'NR == FNR { wanted[$1] = 1; next }
		($1 in wanted) {
			files[$1] = files[$1] " " $2
			dir = $2
			sub(/\/?[^\/]*$/, "", dir)
			if (!seen[$1 SUBSEP dir]++) dirs[$1]++
		}
		END { for (name in dirs) if (dirs[name] > 1) print "names: " name files[name] }' "$scratch/names" "$scratch/index" | sort
}

gate() {
	local tool=$1 got=0 allow
	allow=$(allow_file "$tool")
	run_tool "$tool" ${allow:+-allow "$allow"} . >"$scratch/$tool" 2>&1 || got=$?
	echo "# $tool exit $got"
	sed "s/^/$tool: /" "$scratch/$tool"
	return "$got"
}

status=0
{
	tree_header "$base"
	for tool in twins ruleowner getters; do
		gate "$tool" || status=1
	done
	echo "# names"
	sweepNames
} >"$out"
cat "$out"
exit "$status"
