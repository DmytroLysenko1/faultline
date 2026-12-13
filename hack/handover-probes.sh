#!/usr/bin/env bash
set -euo pipefail
hack=$(cd "$(dirname "$0")" && pwd)
scratch=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$scratch"' EXIT
export GIT_AUTHOR_NAME=probe GIT_AUTHOR_EMAIL=probe@probe GIT_COMMITTER_NAME=probe GIT_COMMITTER_EMAIL=probe@probe
export GUARD_BIN=$scratch/bin WORK_ROOT=$scratch/work STUB_LOG=$scratch/stub.log PLACEMENT_BIN=$scratch/placement
mismatches=0
probes=0

stubs() {
	mkdir -p "$GUARD_BIN"
	cat >"$GUARD_BIN/stub" <<'EOF'
#!/usr/bin/env bash
name=$(basename "$0")
key=$(printf '%s' "${name%.sh}" | tr -c 'A-Za-z0-9' '_')
if [ "$name" = placement ] && { [ "${1:-}" = -owners ] || [ "${1:-}" = -map-name ]; }; then
	exec "$PLACEMENT_BIN" "$@"
fi
if [ "${1:-}" = -allow-name ]; then
	echo "$name.allow"
	exit 0
fi
echo "$name $*" >>"$STUB_LOG"
output=STUB_${key}_OUT
code=STUB_${key}_EXIT
[ -z "${!output:-}" ] || printf '%s\n' "${!output}"
exit "${!code:-0}"
EOF
	chmod +x "$GUARD_BIN/stub"
	(cd "$hack/.." && go build -o "$PLACEMENT_BIN" ./hack/placement)
	for name in placement required-tests.sh twins ruleowner getters mutateowner; do
		ln -s stub "$GUARD_BIN/$name"
	done
}

commit() {
	git -C "$scratch/repo" add -A
	git -C "$scratch/repo" commit -qm "$1"
}

fixture() {
	rm -rf "$scratch/repo" "$WORK_ROOT"
	mkdir -p "$scratch/repo/hack" "$scratch/repo/one" "$scratch/repo/two"
	cp "$hack/guard-lib.sh" "$hack/handover-check.sh" "$hack/dup-sweep.sh" "$hack/mutate-owner.sh" "$scratch/repo/hack/"
	printf 'module fixture\n\ngo 1.27\n' >"$scratch/repo/go.mod"
	printf 'one layer=domain concerns=rule\nthree layer=test concerns=harness\ntwo layer=domain concerns=rule\n' >"$scratch/repo/$("$PLACEMENT_BIN" -map-name)"
	printf 'package one\n\nfunc Shared() int {\n\treturn 1\n}\n\nfunc Old() int {\n\treturn 1\n}\n' >"$scratch/repo/one/one.go"
	printf 'package two\n\nfunc Old() int {\n\treturn 2\n}\n' >"$scratch/repo/two/two.go"
	git -C "$scratch/repo" init -q
	commit base
	base=$(git -C "$scratch/repo" rev-parse HEAD)
}

change() {
	printf 'package two\n\nfunc Shared() int {\n\treturn 2\n}\n\nfunc Single() int {\n\treturn 3\n}\n\ntype Box[T any] struct{ value T }\n\nfunc (Box[T]) Old() {}\n\nfunc TestLike() {}\n' >"$scratch/repo/two/shared.go"
	printf 'package one\n\nfunc Single2() int {\n\treturn 4\n}\n\ntype Box struct{}\n\nfunc TestLike() {}\n' >"$scratch/repo/one/more.go"
	commit change
}

fresh() {
	local file=$WORK_ROOT/s/$1
	mkdir -p "$WORK_ROOT/s"
	(cd "$scratch/repo" && source hack/guard-lib.sh && tree_header "$base") >"$file"
	shift
	[ $# -eq 0 ] || printf '%s\n' "$@" >>"$file"
}

ownersFresh() {
	fresh mutate-owner.out "# package ./one" "# exit ${1:-0}" "# package ./two" "# exit 0"
}

allFresh() {
	fresh dup-sweep.out "# twins exit 0" "names: Shared one/one.go two/shared.go → differs: one counts, two scores" "names: Box one/more.go two/shared.go → merged"
	ownersFresh
	fresh checklist.out
}

handover() {
	(cd "$scratch/repo" && bash hack/handover-check.sh "$@" >"$scratch/got" 2>&1)
}

expect() {
	local name=$1 want=$2 got=0
	shift 2
	if [ -n "${PROBES_FILTER:-}" ] && ! grep -qE "$PROBES_FILTER" <<<"$name"; then
		return 0
	fi
	"$@" || got=$?
	probes=$((probes + 1))
	if [ "$got" = "$want" ]; then
		echo "$name | $want | $got"
		return 0
	fi
	echo "$name | $want | $got MISMATCH"
	sed 's/^/    /' "$scratch/got"
	mismatches=$((mismatches + 1))
}

gotHas() {
	grep -qF -- "$1" "$scratch/got"
}

handoverSaying() {
	local text=$1
	shift
	handover "$@" || return $?
	gotHas "$text"
}

failingSaying() {
	local text=$1 got=0
	shift
	handover "$@" || got=$?
	[ -z "$text" ] || gotHas "$text" || return 9
	return "$got"
}

goodHandover() {
	fixture
	change
	allFresh
	handover s "$base"
}

missing() {
	fixture
	change
	allFresh
	rm "$WORK_ROOT/s/$1"
	failingSaying "missing: $WORK_ROOT/s/$1" s "$base"
}

stale() {
	fixture
	change
	allFresh
	printf 'package one\n\nfunc Later() int {\n\treturn 5\n}\n' >"$scratch/repo/one/later.go"
	git -C "$scratch/repo" add -A
	commit later
	fresh dup-sweep.out
	ownersFresh
	fresh checklist.out
	sed -i.bak '1s/.*/# tree not-this-tree/' "$WORK_ROOT/s/$1"
	failingSaying "stale: $WORK_ROOT/s/$1" s "$base"
}

uncommittedChangeIsStale() {
	fixture
	change
	allFresh
	printf '\n' >>"$scratch/repo/one/more.go"
	failingSaying "stale: $WORK_ROOT/s/dup-sweep.out" s "$base"
}

untrackedFileIsStale() {
	fixture
	change
	allFresh
	printf 'package one\n' >"$scratch/repo/one/new.go"
	failingSaying "stale: $WORK_ROOT/s/mutate-owner.out" s "$base"
}

dupAnswer() {
	fixture
	change
	allFresh
	fresh dup-sweep.out "names: Shared one/one.go two/shared.go$1"
	failingSaying "${2:-}" s "$base"
}

toolFails() {
	fixture
	change
	allFresh
	failingSaying "$2" s "$base"
}

placementGetsChecklist() {
	fixture
	change
	allFresh
	handover s "$base" || return $?
	grep -qxF "placement -checklist $WORK_ROOT/s/checklist.out ." "$STUB_LOG"
}

brokenCommit() {
	fixture
	printf '%s\n' "$1" >"$scratch/repo/two/bad.go"
	commit broken
	rm "$scratch/repo/two/bad.go"
	commit repaired
	allFresh
	failingSaying "git rebase -x 'go build ./... && go vet ./...' over the commits after $base: exit 1, its own message is above" s "$base"
}

rebaseLeavesRepo() {
	fixture
	change
	allFresh
	local before
	before=$(git -C "$scratch/repo" for-each-ref | shasum)
	handover s "$base" || return $?
	[ "$(git -C "$scratch/repo" for-each-ref | shasum)" = "$before" ] || return 8
	[ -z "$(git -C "$scratch/repo" worktree list | sed 1d)" ] || return 7
}

sweep() {
	(cd "$scratch/repo" && bash hack/dup-sweep.sh "$@" >"$scratch/got" 2>&1)
}

sweepLists() {
	fixture
	change
	sweep s "$base" || return $?
	gotHas "$1" || return 9
	cmp -s "$scratch/got" "$WORK_ROOT/s/dup-sweep.out" || return 8
}

sweepOmits() {
	fixture
	change
	sweep s "$base" || return $?
	! grep -qE "$1" "$scratch/got"
}

sweepGate() {
	fixture
	change
	local got=0
	sweep s "$base" || got=$?
	gotHas "$1" || return 9
	return "$got"
}

sweepThenHandover() {
	fixture
	change
	sweep s "$base" || return $?
	ownersFresh
	fresh checklist.out
	handover s "$base"
}

sweepAllowFlag() {
	fixture
	change
	: >"$scratch/repo/hack/twins.allow"
	sweep s "$base" || return $?
	grep -qxF "twins -allow hack/twins.allow ." "$STUB_LOG" || return 9
	grep -qxF "ruleowner ." "$STUB_LOG"
}

owner() {
	(cd "$scratch/repo" && bash hack/mutate-owner.sh "$@" >"$scratch/got" 2>&1)
}

ownerRuns() {
	fixture
	change
	local got=0
	owner s "$base" || got=$?
	gotHas "$1" || return 9
	cmp -s "$scratch/got" "$WORK_ROOT/s/mutate-owner.out" || return 8
	return "$got"
}

ownerAllow() {
	fixture
	change
	: >"$scratch/repo/hack/mutateowner.allow"
	owner s "$base" || return $?
	grep -qxF "mutateowner -allow hack/mutateowner.allow ./one" "$STUB_LOG"
}

ownerThenHandover() {
	fixture
	change
	allFresh
	owner s "$base" || return $?
	handover s "$base"
}

ownerOnlyTouched() {
	fixture
	mkdir -p "$scratch/repo/three"
	printf 'package one\n\nfunc Later() int {\n\treturn 5\n}\n' >"$scratch/repo/one/later.go"
	printf 'package three\n' >"$scratch/repo/three/three.go"
	commit "one and a harness"
	owner s "$base" || return $?
	[ "$(sed -n 's/^# package //p' "$scratch/got")" = ./one ] || return 9
}

ownerReorderedRow() {
	fixture
	printf 'one concerns=rule layer=domain\nthree layer=test concerns=harness\ntwo layer=domain concerns=rule\n' >"$scratch/repo/$("$PLACEMENT_BIN" -map-name)"
	printf 'package one\n\nfunc Later() int {\n\treturn 5\n}\n' >"$scratch/repo/one/later.go"
	commit "one with its row reordered"
	owner s "$base" || return $?
	[ "$(sed -n 's/^# package //p' "$scratch/got")" = ./one ] || return 9
}

ownerDeletedPackage() {
	fixture
	git -C "$scratch/repo" rm -q two/two.go
	printf 'package one\n\nfunc Later() int {\n\treturn 5\n}\n' >"$scratch/repo/one/later.go"
	commit "one changed, two deleted"
	owner s "$base" || return $?
	[ "$(sed -n 's/^# package //p' "$scratch/got")" = ./one ] || return 9
}

ownerDeletedTest() {
	fixture
	printf 'package one\n' >"$scratch/repo/one/one_test.go"
	commit "one with a test"
	base=$(git -C "$scratch/repo" rev-parse HEAD)
	git -C "$scratch/repo" rm -q one/one_test.go
	commit "the test of one deleted"
	owner s "$base" || return $?
	[ "$(sed -n 's/^# package //p' "$scratch/got")" = ./one ] || return 9
}

unmappedOwner() {
	fixture
	mkdir -p "$scratch/repo/internal/domain/fresh"
	printf 'package fresh\n' >"$scratch/repo/internal/domain/fresh/fresh.go"
	commit "an owner package without a row"
}

ownerUnmapped() {
	unmappedOwner
	owner s "$base" || return $?
}

handoverUnmapped() {
	unmappedOwner
	fresh mutate-owner.out
	failingSaying "placement -owners: exit 1, its own message is above" s "$base"
}

handoverBrokenMap() {
	fixture
	change
	printf 'internal/domain max=many\n' >>"$scratch/repo/$("$PLACEMENT_BIN" -map-name)"
	commit "a map row placement cannot parse"
	allFresh
	failingSaying "placement -owners: exit 2, its own message is above" s "$base"
}

ownerNothingTouched() {
	fixture
	owner s "$base" || return $?
	gotHas "# no owner package touched since $base"
}

ownerSections() {
	fixture
	change
	allFresh
	fresh mutate-owner.out "$@"
	failingSaying "mutate-owner.out: its packages are not the owners touched since $base" s "$base"
}

ownerFinding() {
	fixture
	change
	allFresh
	ownersFresh 1
	failingSaying "mutate-owner.out: findings" s "$base"
}

reset() {
	: >"$STUB_LOG"
	unset STUB_placement_EXIT STUB_required_tests_EXIT STUB_twins_EXIT STUB_twins_OUT STUB_mutateowner_EXIT STUB_mutateowner_OUT
}

probe() {
	reset
	expect "$@"
}

handoverProbes() {
	probe "handover: everything fresh, answered and green passes" 0 goodHandover
	probe "handover: usage without base" 2 handover s
	probe "handover: missing dup-sweep.out fails" 1 missing dup-sweep.out
	probe "handover: missing mutate-owner.out fails" 1 missing mutate-owner.out
	probe "handover: missing checklist.out fails" 1 missing checklist.out
	probe "handover: stale dup-sweep.out fails" 1 stale dup-sweep.out
	probe "handover: stale mutate-owner.out fails" 1 stale mutate-owner.out
	probe "handover: stale checklist.out fails" 1 stale checklist.out
	probe "handover: an uncommitted edit makes the outputs stale" 1 uncommittedChangeIsStale
	probe "handover: a new untracked file makes the outputs stale" 1 untrackedFileIsStale
	probe "handover: dup line without answer fails" 1 dupAnswer "" "unanswered dup-sweep line: names: Shared"
	probe "handover: dup line differs without reason fails" 1 dupAnswer " → differs: " "unanswered dup-sweep line"
	probe "handover: dup line with unknown answer fails" 1 dupAnswer " → later" "unanswered dup-sweep line"
	probe "handover: dup line merged passes" 0 dupAnswer " → merged"
	probe "handover: dup line differs with reason passes" 0 dupAnswer " → differs: two rounds up"
	probe "handover: placement gets the slice checklist" 0 placementGetsChecklist
	STUB_placement_EXIT=1 expect "handover: placement findings fail" 1 toolFails placement "placement -checklist: exit 1, its own message is above"
	reset
	STUB_required_tests_EXIT=1 expect "handover: required-tests failure fails" 1 toolFails required "hack/required-tests.sh: exit 1, its own message is above"
	probe "handover: a middle commit that does not build fails" 1 brokenCommit $'package two\n\nfunc Broken() int {\n\treturn "x"\n}'
	probe "handover: a middle commit that fails vet fails" 1 brokenCommit $'package two\n\nimport "fmt"\n\nfunc Vet() string {\n\treturn fmt.Sprintf("%d", "x")\n}'
	probe "handover: the rebase leaves refs and worktrees untouched" 0 rebaseLeavesRepo
}

sweepProbes() {
	probe "dup-sweep: usage without base" 2 sweep s
	probe "dup-sweep: changed name declared in another package is listed" 0 sweepLists "names: Shared one/one.go two/shared.go"
	probe "dup-sweep: generic type name is listed without its parameters" 0 sweepLists "names: Box one/more.go two/shared.go"
	probe "dup-sweep: output starts with the tree header" 0 sweepLists "# tree "
	probe "dup-sweep: a name declared once is not listed" 0 sweepOmits "names: Single "
	probe "dup-sweep: a name only in unchanged files is not listed" 0 sweepOmits "names: Old "
	probe "dup-sweep: test-shaped names are not listed" 0 sweepOmits "TestLike"
	STUB_twins_EXIT=1 STUB_twins_OUT="func 9 nodes: a@x b@y 1" expect "dup-sweep: a failing gate tool fails with its lines" 1 sweepGate "twins: func 9 nodes: a@x b@y 1"
	reset
	STUB_twins_OUT="twin" expect "dup-sweep: a passing gate tool still records its exit" 0 sweepGate "# twins exit 0"
	probe "dup-sweep: an allow file is passed only when it exists" 0 sweepAllowFlag
	probe "dup-sweep: its unanswered output blocks the handover" 1 sweepThenHandover
}

ownerProbes() {
	probe "mutate-owner: usage without base" 2 owner s
	probe "mutate-owner: package arguments are a usage error" 2 owner s "$base" ./one
	probe "mutate-owner: only touched owners run, harness rows never" 0 ownerOnlyTouched
	probe "mutate-owner: nothing touched records it and passes" 0 ownerNothingTouched
	probe "mutate-owner: a row with its layer after another field keeps its package" 0 ownerReorderedRow
	probe "mutate-owner: a deleted package with a stale row is not listed" 0 ownerDeletedPackage
	probe "mutate-owner: a deleted test of a package that stays lists its owner" 0 ownerDeletedTest
	expect "mutate-owner: an owner package without a row fails" 1 ownerUnmapped
	probe "handover: an owner package without a row fails" 1 handoverUnmapped
	probe "handover: a map placement cannot parse is reported with exit 2" 1 handoverBrokenMap
	probe "mutate-owner: each package gets a section" 0 ownerRuns "# package ./two"
	STUB_mutateowner_EXIT=1 STUB_mutateowner_OUT="one.go:3 ==/!= killed only outside the owner" expect "mutate-owner: a finding fails and is recorded" 1 ownerRuns "killed only outside the owner"
	reset
	STUB_mutateowner_EXIT=2 expect "mutate-owner: a usage error of the tool exits 2" 2 ownerRuns "# exit 2"
	probe "mutate-owner: an allow file is passed only when it exists" 0 ownerAllow
	probe "mutate-owner: its output is fresh for the handover" 0 ownerThenHandover
	probe "handover: mutate-owner.out missing a touched owner fails" 1 ownerSections "# package ./one" "# exit 0"
	probe "handover: mutate-owner.out with no packages fails" 1 ownerSections
	probe "handover: a recorded mutate-owner finding fails" 1 ownerFinding
}

stubs
fixture
handoverProbes
sweepProbes
ownerProbes
echo "$probes probes, $mismatches MISMATCH"
[ "$mismatches" = 0 ]
