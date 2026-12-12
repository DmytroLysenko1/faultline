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

add_judge() {
	mkdir -p "$repo/hack/allowgrowth"
	printf 'package main\n' > "$repo/hack/allowgrowth/main.go"
}

loosen() {
	forbid 'time\.Sleep'
}

decision_lines() {
	local start=$1
	loosen
	local probe
	probe=$(commit probe-loosen)
	"$tool" -repo "$repo" -base "$start" -head "$probe" 2>&1 | sed -n 's/.*: append "\(.*\)" to hack\/owner-decisions in a commit before [0-9a-f]*$/\1/p'
	git -C "$repo" reset -q --hard "$start"
}

write_decisions() {
	decision_lines "$1" > "$work/decisions.tmp"
	mkdir -p "$repo/hack"
	cp "$work/decisions.tmp" "$repo/hack/owner-decisions"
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

new_repo bootstrap-ok none
add_judge
write_decisions "$base"
printf 'k 1 — baseline\n' > "$repo/hack/sleep.allow"
commit decisions > /dev/null
add_judge
loosen
commit rollout > /dev/null
expect bootstrap-ok 0
pr_head=$(git -C "$repo" rev-parse HEAD)
git -C "$repo" checkout -q -b dev "$base"
git -C "$repo" -c user.name=c -c user.email=c@c merge -q --no-ff -m merge "$pr_head"
expect merge-commit-push-run 0
git -C "$repo" checkout -q -b squashed "$base"
git -C "$repo" -c user.name=c -c user.email=c@c merge -q --squash "$pr_head"
commit squash > /dev/null
expect squash-push-run 1

new_repo bootstrap-anchor-with-code none
write_decisions "$base"
printf 'package a\n' > "$repo/a.go"
commit decisions > /dev/null
add_judge
loosen
commit rollout > /dev/null
expect bootstrap-anchor-with-code 1

new_repo anchor-with-baseline-outside-bootstrap judge
write_decisions "$base"
printf 'k 1 — baseline\n' > "$repo/hack/sleep.allow"
commit decisions > /dev/null
loosen
commit rollout > /dev/null
expect anchor-with-baseline-outside-bootstrap 1

new_repo bootstrap-no-anchor none
add_judge
loosen
commit rollout > /dev/null
expect bootstrap-no-anchor 1

new_repo bootstrap-anchor-not-first none
add_judge
start=$(commit judge)
write_decisions "$start"
commit decisions > /dev/null
loosen
commit rollout > /dev/null
expect bootstrap-anchor-not-first 1

new_repo decisions-mixed judge
write_decisions "$base"
loosen
commit mixed > /dev/null
expect decisions-mixed 1

new_repo two-decision-commits judge
write_decisions "$base"
commit decisions > /dev/null
loosen
commit rollout > /dev/null
printf '# second\n' >> "$repo/hack/owner-decisions"
commit decisions-again > /dev/null
expect two-decision-commits 1

new_repo loosen-before-anchor judge
write_decisions "$base"
mv "$repo/hack/owner-decisions" "$work/held"
loosen
commit loosen > /dev/null
mv "$work/held" "$repo/hack/owner-decisions"
commit decisions > /dev/null
expect loosen-before-anchor 1

new_repo anchor-in-middle judge
printf 'package a\n' > "$repo/a.go"
start=$(commit unrelated)
write_decisions "$start"
commit decisions > /dev/null
loosen
commit rollout > /dev/null
expect anchor-in-middle 0

new_repo tightening-no-anchor judge
forbid 'time\.Sleep' 'time\.AfterFunc' 'time\.Tick'
commit tighten > /dev/null
expect tightening-no-anchor 0

new_repo loosening-no-anchor judge
loosen
commit loosen > /dev/null
expect loosening-no-anchor 1

new_repo required-added judge
printf 'cmd/faultline TestEveryEnvVariableReportsUnderItsOwnName cmd/faultline/envnames_test.go\n' > "$repo/hack/required-tests"
commit require > /dev/null
expect required-added 0

new_repo required-removed judge
printf 'cmd/faultline TestEveryEnvVariableReportsUnderItsOwnName cmd/faultline/envnames_test.go\ncmd/faultctl TestEveryEnvVariableReportsUnderItsOwnName cmd/faultctl/envnames_test.go\n' > "$repo/hack/required-tests"
base=$(commit require)
printf 'cmd/faultline TestEveryEnvVariableReportsUnderItsOwnName cmd/faultline/envnames_test.go\n' > "$repo/hack/required-tests"
commit drop > /dev/null
expect required-removed 1

accepted_file() {
	mkdir -p "$repo/cmd/faultline/testdata"
	printf '%b' "$1" > "$repo/cmd/faultline/testdata/env-accepted"
}

new_repo accepted-added judge
accepted_file 'A\n'
base=$(commit accepted)
accepted_file 'A\nB\n'
commit accept > /dev/null
expect accepted-added 1

new_repo accepted-removed judge
accepted_file 'A\nB\n'
base=$(commit accepted)
accepted_file 'A\n'
commit drop > /dev/null
expect accepted-removed 0

repin_line() {
	printf 'cmd/faultline TestEveryEnvVariableReportsUnderItsOwnName cmd/faultline/envnames_test.go %s\n' "$1" > "$repo/hack/required-tests"
}

new_repo required-repinned judge
repin_line 0123456789ab
base=$(commit pin)
repin_line ba9876543210
commit repin > /dev/null
expect required-repinned 1

new_repo required-repinned-decided judge
repin_line 0123456789ab
base=$(commit pin)
repin_line ba9876543210
probe=$(commit probe-repin)
"$tool" -repo "$repo" -base "$base" -head "$probe" 2>&1 | sed -n 's/.*: append "\(.*\)" to hack\/owner-decisions in a commit before [0-9a-f]*$/\1/p' > "$work/repin.tmp"
git -C "$repo" reset -q --hard "$base"
cp "$work/repin.tmp" "$repo/hack/owner-decisions"
commit decisions > /dev/null
repin_line ba9876543210
commit repin > /dev/null
expect required-repinned-decided 0

exit $status
