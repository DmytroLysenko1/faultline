#!/usr/bin/env bash
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
list=hack/required-tests
envTest=TestEveryEnvVariableReportsUnderItsOwnName
rowsFile=envrows_test.go
mainOnly='{{if .Module}}{{if .Module.Main}}{{.ImportPath}}{{end}}{{end}}'
allFiles='{{range .GoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .TestGoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}'
testFiles='{{range .TestGoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{$.Dir}}/{{.}}{{"\n"}}{{end}}'
testOnly() {
	comm -23 <(go list -deps -test -f "$mainOnly" "./$1" | sed 's/ .*//; /\.test$/d' | sort -u) \
		<(go list -deps -f "$mainOnly" "./$1" | sort -u)
}
closure() {
	echo "$2"
	go list -f "$testFiles" "./$1" | sed "s|^$PWD/||" | grep -v "/$rowsFile\$"
	testOnly "$1" | while read -r helper; do
		go list -f "$allFiles" "$helper" | sed "s|^$PWD/||"
	done
}
digest() {
	(cd "$repo" && closure "$1" "$2" | sort -u | while read -r file; do
		printf '%s\n' "$file"
		cat "$file"
	done) | shasum -a 256 | cut -c1-12
}
if [ "${1:-}" = "--list" ]; then
	echo "$list"
	exit 0
fi
if [ "${1:-}" = "--digest" ]; then
	repo=$2
	digest "$3" "$4"
	exit 0
fi
repo=$1
if [ ! -f "$repo/$list" ]; then
	echo "no env-table binaries yet (J1)"
	exit 0
fi
status=0
binaries() {
	local absolute
	absolute=$(cd "$repo" && pwd) || return 2
	(cd "$here/.." && run_tool placement -binaries "$absolute")
}
envTested() {
	awk -v test="$envTest" '$2 == test {print $1}' "$repo/$list" | sort -u
}
if ! mains=$(binaries); then
	echo "placement -binaries failed, its error is above"
	exit 2
fi
while read -r pkg; do
	echo "binary without a required env-table test: $pkg"
	status=1
done < <(comm -23 <(printf '%s\n' "$mains") <(envTested))
while read -r pkg; do
	echo "required env-table test outside a binary: $pkg"
	status=1
done < <(comm -13 <(printf '%s\n' "$mains") <(envTested))
listed() {
	(cd "$repo" && go test -list "^$2\$" "./$1" 2>&1)
}
passes() {
	(cd "$repo" && go test -count=1 -run "^$2\$" "./$1" 2>&1)
}
while read -r pkg test pin want; do
	case "$pkg" in "" | "#"*) continue ;; esac
	if ! output=$(listed "$pkg" "$test"); then
		echo "go test -list failed for $pkg:"
		printf '%s\n' "$output"
		status=1
		continue
	fi
	if ! grep -qx "$test" <<<"$output"; then
		echo "required test missing: $pkg $test"
		status=1
		continue
	fi
	if [ ! -f "$repo/$pin" ]; then
		echo "pinned file missing: $pin, re-pin needs an owner decision"
		status=1
	fi
	if [ -f "$repo/$pin" ] && [ "$(digest "$pkg" "$pin")" != "$want" ]; then
		echo "pinned test logic changed: $pin, re-pin needs an owner decision"
		status=1
	fi
	if ! output=$(passes "$pkg" "$test"); then
		echo "required test fails: $pkg $test"
		printf '%s\n' "$output"
		status=1
	fi
done <"$repo/$list"
exit $status
