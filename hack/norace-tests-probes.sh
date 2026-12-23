#!/usr/bin/env bash
set -uo pipefail
check=$(cd "$(dirname "$0")" && pwd)/norace-tests.sh
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

test_file() {
	printf '//go:build %s\n\npackage %s\n\nimport "testing"\n\nfunc %s(t *testing.T) {\n\t%s\n}\n' "$3" "$2" "$4" "$5" >"$1"
}
fixture() {
	local repo=$scratch/$1
	mkdir -p "$repo/app"
	printf 'module fixture\n\ngo 1.27\n' >"$repo/go.mod"
	printf 'package app\n' >"$repo/app/app.go"
	test_file "$repo/app/both_test.go" app 'race || !race' TestBoth 't.Error("the race run owns this test")'
	echo "$repo"
}
mismatch=0
expect() {
	local output got
	output=$(cd "$2" && "$check" 2>&1)
	got=$?
	if [ "$got" != "$3" ] || ! grep -q -- "$4" <<<"$output"; then
		printf 'MISMATCH %s: exit %s, want %s with "%s"\n%s\n' "$1" "$got" "$3" "$4" "$output"
		mismatch=1
		return
	fi
	echo "ok $1"
}

expect "no test without -race" "$(fixture none)" 1 'no test is compiled only without -race'

inside=$(fixture inside)
test_file "$inside/app/probe_test.go" app '!race' TestInside 't.Log("held")'
expect "a passing test inside the package" "$inside" 0 '^--- PASS: TestInside '
test_file "$inside/app/later_test.go" app_test '!race && !windows' TestLater 't.Error("too much")'
expect "a new red test in the external package under a longer tag" "$inside" 1 'TestLater of fixture/app did not pass'

skipped=$(fixture skipped)
test_file "$skipped/app/probe_test.go" app '!race' TestSkipped 't.Run("inner", func(t *testing.T) { t.Skip("not here") })'
expect "a skipped subtest" "$skipped" 1 'a test of fixture/app was skipped'

stopped='if os.Getenv("GODEBUG") != "" { t.Error("a stopped world without the sampler") }'
plain=$(fixture plain)
test_file "$plain/app/probe_test.go" app '!race' TestPlain "$stopped"
sed -i.bak 's/^import "testing"/import (\n\t"os"\n\t"testing"\n)/' "$plain/app/probe_test.go" && rm "$plain/app/probe_test.go.bak"
expect "a test that does not sample the heap" "$plain" 0 '^--- PASS: TestPlain '

exit "$mismatch"
