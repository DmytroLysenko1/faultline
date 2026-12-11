#!/usr/bin/env bash
set -uo pipefail
tool=$1
work=$2
rm -rf "$work"
mkdir -p "$work"

commit() {
	git -C "$repo" add -A
	git -C "$repo" -c user.name=c -c user.email=c@c commit -qm "$1"
	git -C "$repo" rev-parse HEAD
}

forbid() {
	printf 'version: "2"\nlinters:\n  settings:\n    forbidigo:\n      forbid:\n' > "$repo/.golangci.yml"
	for pattern in "$@"; do
		printf '        - pattern: %s\n' "$pattern" >> "$repo/.golangci.yml"
	done
}

new_repo() {
	repo=$work/$1
	mkdir -p "$repo/hack"
	git -C "$repo" init -q -b main
	printf 'verify-static: lint\nlint:\n\tgolangci-lint run\n' > "$repo/Makefile"
	forbid 'time\.Sleep' 'time\.AfterFunc'
	if [ "$2" = judge ]; then
		mkdir -p "$repo/hack/allowgrowth"
		printf 'package main\n' > "$repo/hack/allowgrowth/main.go"
	fi
	base=$(commit base)
}

status=0
expect() {
	local name=$1 want=$2 got
	"$tool" -pr -repo "$repo" -base "$base" -head HEAD > "$work/$name.out" 2>&1
	got=$?
	local mark=""
	[ "$got" = "$want" ] || { mark=" MISMATCH"; status=1; }
	echo "$name want=$want got=$got$mark"
}
accepted_file() {
	mkdir -p "$repo/cmd/$1/testdata"
	printf '%b' "$2" > "$repo/cmd/$1/testdata/env-accepted"
}
scenario() {
	new_repo "$1" judge
	accepted_file faultline "$2"
	base=$(commit accepted)
	accepted_file "${4:-faultline}" "$3"
	commit change > /dev/null
	expect "$1" "$5"
}
scenario accepted-name-added 'A\nB\n' 'A\nB\nNEW\n' faultline 1
scenario accepted-name-removed 'A\nB\n' 'A\n' faultline 0
scenario accepted-file-new-binary '' 'NEW\n' faultnew 1
scenario accepted-unchanged 'A\n' 'A\n' faultline 0
scenario accepted-lowercase 'A\n' 'A\nnew\n' faultline 2
scenario accepted-two-names-on-a-line 'A\n' 'A B\n' faultline 2
scenario accepted-blank-line 'A\n' 'A\n\n' faultline 2
scenario accepted-unsorted 'A\n' 'B\nA\n' faultline 2
scenario accepted-duplicate 'A\n' 'A\nA\n' faultline 2
scenario accepted-comment 'A\n' '# NEW\nA\n' faultline 2
exit $status
