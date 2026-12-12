#!/usr/bin/env bash
set -uo pipefail
check=$(cd "$(dirname "$0")" && pwd)/required-tests.sh
list=$("$check" --list)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
mkdir "$scratch/bin"
(cd "$(dirname "$check")/.." && go build -o "$scratch/bin/placement" ./hack/placement) || exit 2
export GUARD_BIN=$scratch/bin
pinLine='cmd/app TestEveryEnvVariableReportsUnderItsOwnName cmd/app/env_test.go'
edit() {
	sed "$2" "$1" >"$1.edited" && mv "$1.edited" "$1"
}
names() {
	printf 'package main\n\nfunc Names() []string {\n\treturn []string{%s}\n}\n' "$2" >"$1/cmd/app/env.go"
}
rows() {
	printf 'package main\n\nfunc envRows() []string {\n\treturn []string{\n%b\t}\n}\n' "$2" >"$1/cmd/app/envrows_test.go"
}
pin() {
	printf '%s %s\n' "$pinLine" "$("$check" --digest "$1" cmd/app cmd/app/env_test.go)" >"$1/$list"
}
fixture() {
	local repo=$scratch/$1
	mkdir -p "$repo/hack" "$repo/cmd/app" "$repo/pkg/envcheck"
	printf 'module fixture\n\ngo 1.27\n' >"$repo/go.mod"
	printf 'package main\n\nfunc main() {\n}\n' >"$repo/cmd/app/main.go"
	names "$repo" '"A"'
	rows "$repo" '\t\t"A",\n'
	printf 'package envcheck\n\nimport "slices"\n\nfunc Same(names, rows []string) bool {\n\treturn slices.Equal(names, rows)\n}\n' \
		>"$repo/pkg/envcheck/envcheck.go"
	printf 'package main\n\nimport "fixture/pkg/envcheck"\n\nfunc sameNames(names, rows []string) bool {\n\treturn envcheck.Same(names, rows)\n}\n' \
		>"$repo/cmd/app/helpers_test.go"
	printf 'package main\n\nimport "testing"\n\nfunc TestEveryEnvVariableReportsUnderItsOwnName(t *testing.T) {\n\tif !sameNames(Names(), envRows()) {\n\t\tt.Fatalf("env names %%v, rows %%v", Names(), envRows())\n\t}\n}\n' \
		>"$repo/cmd/app/env_test.go"
	pin "$repo"
	echo "$repo"
}
mismatch=0
expect() {
	"$check" "$2" >/dev/null 2>&1
	local got=$?
	if [ "$got" != "$3" ]; then
		echo "MISMATCH $1: exit $got, want $3"
		mismatch=1
		return
	fi
	echo "ok $1"
}
base=$(fixture base)
expect "pinned fixture as committed" "$base" 0
norow=$(fixture norow)
names "$norow" '"A", "B"'
expect "new env without its row: the pinned test is red" "$norow" 1
withrow=$(fixture withrow)
names "$withrow" '"A", "B"'
rows "$withrow" '\t\t"A",\n\t\t"B",\n'
expect "new env with its row in the unpinned rows file" "$withrow" 0
logic=$(fixture logic)
edit "$logic/cmd/app/env_test.go" 's/!sameNames(Names(), envRows())/len(Names()) < 0/'
expect "pinned test logic changed" "$logic" 1
neuter=$(fixture neuter)
edit "$neuter/pkg/envcheck/envcheck.go" 's/return slices.Equal(names, rows)/return len(names) >= 0 || slices.Equal(names, rows)/'
names "$neuter" '"A", "B"'
expect "neuter-helper-unpinned: the test-only helper is weakened and a new env has no row" "$neuter" 1
sibling=$(fixture sibling)
edit "$sibling/cmd/app/helpers_test.go" 's/return envcheck.Same(names, rows)/return len(rows) > 0 || envcheck.Same(names, rows)/'
names "$sibling" '"A", "B"'
expect "sibling _test.go helper weakened and a new env has no row" "$sibling" 1
prodonly=$(fixture prodonly)
printf 'package main\n\nfunc Count() int {\n\treturn len(Names())\n}\n' >"$prodonly/cmd/app/count.go"
expect "a prod-only change outside the test-only closure keeps the pin" "$prodonly" 0
repin=$(fixture repin)
edit "$repin/cmd/app/env_test.go" 's/env names/names/'
pin "$repin"
expect "re-pinned digest (the decision line is allowgrowth's: pr-probes required-repinned)" "$repin" 0
renamed=$(fixture renamed)
edit "$renamed/cmd/app/env_test.go" 's/TestEveryEnvVariableReportsUnderItsOwnName/TestRenamed/'
expect "pinned test renamed" "$renamed" 1
prefix=$(fixture prefix)
edit "$prefix/cmd/app/env_test.go" 's/TestEveryEnvVariableReportsUnderItsOwnName/TestEveryEnvVariableReportsUnderItsOwnNameToo/'
expect "pinned name only as a prefix" "$prefix" 1
newbin=$(fixture newbin)
mkdir -p "$newbin/cmd/tool"
printf 'package main\n\nfunc main() {\n}\n' >"$newbin/cmd/tool/main.go"
expect "binary without a required env-table test: a new cmd/tool" "$newbin" 1
library=$(fixture library)
mkdir -p "$library/cmd/shared"
printf 'package shared\n\nfunc Names() []string {\n\treturn nil\n}\n' >"$library/cmd/shared/shared.go"
expect "a non-main package under cmd needs no env-table test" "$library" 0
stray=$(fixture stray)
printf 'package envcheck\n\nimport "testing"\n\nfunc TestEveryEnvVariableReportsUnderItsOwnName(t *testing.T) {\n}\n' \
	>"$stray/pkg/envcheck/env_test.go"
printf 'pkg/envcheck TestEveryEnvVariableReportsUnderItsOwnName pkg/envcheck/env_test.go %s\n' \
	"$("$check" --digest "$stray" pkg/envcheck pkg/envcheck/env_test.go)" >>"$stray/$list"
expect "required env-table test outside a binary, pinned and green" "$stray" 1
unlisted=$(fixture unlisted)
rm "$unlisted/$list"
expect "no required-tests list yet: binaries wait for J1" "$unlisted" 0
if [ "$("$check" "$unlisted")" != "no env-table binaries yet (J1)" ]; then
	echo "MISMATCH no required-tests list: the J1 note is missing"
	mismatch=1
fi
says() {
	local output
	output=$("$check" "$2" 2>&1)
	if ! grep -qxF -- "$3" <<<"$output"; then
		echo "MISMATCH $1: no line '$3' in:"
		printf '%s\n' "$output"
		mismatch=1
		return
	fi
	echo "ok $1"
}
gone=$(fixture gone)
edit "$gone/$list" 's|cmd/app/env_test.go|cmd/app/gone_test.go|'
says "a pin file that is gone is named as gone" "$gone" "pinned file missing: cmd/app/gone_test.go, re-pin needs an owner decision"
says "a changed pin is named as changed" "$logic" "pinned test logic changed: cmd/app/env_test.go, re-pin needs an owner decision"
unbuilt=$(fixture unbuilt)
printf 'package main\n\nfunc broken() int {\n\treturn "x"\n}\n' >"$unbuilt/cmd/app/broken.go"
says "a package that does not build is named as not listable" "$unbuilt" "go test -list failed for cmd/app:"
exit $mismatch
