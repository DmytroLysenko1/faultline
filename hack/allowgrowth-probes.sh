#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
root=$(cd "$here/.." && pwd)
scratch=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$scratch"' EXIT
export GIT_AUTHOR_NAME=probe GIT_AUTHOR_EMAIL=probe@probe GIT_COMMITTER_NAME=probe GIT_COMMITTER_EMAIL=probe@probe
mismatches=0
weakenings=0
expectedWeakenings=14
expectedScenarios=29

mkdir "$scratch/repo"
guard_archive "$root" HEAD "$scratch/repo"
(cd "$scratch/repo" && go build -o "$scratch/allowgrowth" ./hack/allowgrowth)
git -C "$scratch/repo" init -q
git -C "$scratch/repo" add -A
git -C "$scratch/repo" commit -qm base

probe() {
	local name=$1 want=$2 edit=$3 unwanted=${4:-} got=0
	git -C "$scratch/repo" reset -q --hard
	(cd "$scratch/repo" && eval "$edit")
	git -C "$scratch/repo" add -A
	if git -C "$scratch/repo" diff --cached --quiet; then
		echo "probe MISMATCH: $name: the edit changed no file"
		mismatches=$((mismatches + 1))
		return
	fi
	git -C "$scratch/repo" commit -qm "$name"
	(cd "$scratch/repo" && "$scratch/allowgrowth" -repo . -base HEAD~1 -head HEAD >"$scratch/out") || got=$?
	git -C "$scratch/repo" reset -q --hard HEAD~1
	if [ "$got" != "$want" ]; then
		echo "probe MISMATCH: $name: allowgrowth rc $got, want $want"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
	if [ -n "$unwanted" ] && grep -q "$unwanted" "$scratch/out"; then
		echo "probe MISMATCH: $name: allowgrowth printed a line with $unwanted"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}

weakening() {
	weakenings=$((weakenings + 1))
	probe "$@"
}

weakening "a weakened pattern check" 1 "perl -pi -e 's/selects no \\\$\\\$name\"; exit 1;/selects no \\\$\\\$name\"; exit 0;/' Makefile"
weakening "a wrapped prerequisite list with a changed guard tool" 1 \
	"perl -pi -e 's/^verify-static: mod-check lint /verify-static: mod-check \\\\\\n\\tlint /' Makefile && printf '\\n' >>hack/twins/main.go"
weakening "an added guard prerequisite" 1 "printf 'verify-static: gen-check\\n' >>Makefile"
weakening "an ignored guard tool failure" 1 "perl -pi -e 's/(-allow-name\\) \\.)\$/\$1 || true/' Makefile"
weakening "an ignore-errors prefix inside a define" 1 "perl -pi -e 's/^\\t\\@listed=/\\t-\\@listed=/' Makefile"
weakening "an ignore-errors prefix through a variable" 1 \
	"perl -pi -e 's/^(\\t)(\\\$\\(GOLANGCI_LINT\\) run)/\$1\\\$(IGNORE)\$2/; print \"IGNORE := -\\n\" if \$. == 1' Makefile"
weakening "an exported GOFLAGS" 1 "perl -pi -e 'print \"export GOFLAGS := -run=^\\\$\\\$\\n\" if \$. == 1' Makefile"
weakening "a double-colon rule that ignores the check" 1 \
	"printf 'shutdown-tests-check::\\n\\t@true || true\\n' >>Makefile"
weakening "a recipe skipped on GitHub Actions" 1 "perl -pi -e 's/^(lint: .*)\$/ifdef GITHUB_ACTIONS\\nlint:\\n\\t\\@true\\nelse\\n\$1/; s/^(\\t\\@if command -v shellcheck.*)\$/\$1\\nendif/' Makefile"
weakening "a CI script that exits early" 1 "perl -pi -e 'print \"exit 0\\n\" if \$. == 2' hack/c1-check.sh"
weakening "a job-level if false in CI" 1 "perl -pi -e 's/^(    runs-on: ubuntu-24.04)\$/    if: false\\n\$1/ if \$. < 20' .github/workflows/ci.yml"
weakening "a continue-on-error in CI" 1 "perl -pi -e 's/^(    runs-on: ubuntu-24.04)\$/    continue-on-error: true\\n\$1/ if \$. < 20' .github/workflows/ci.yml"
weakening "a CI that drops its pull_request trigger" 1 "perl -ni -e 'print unless /^  pull_request:\$/' .github/workflows/ci.yml"
weakening "a CI on pull_request_target" 1 "perl -pi -e 's/^  pull_request:\$/  pull_request_target:/' .github/workflows/ci.yml"
probe "a new GNUmakefile that exports GOFLAGS over the Makefile" 1 \
	"printf 'include Makefile\\nexport GOFLAGS := -run=^\\$\\$\\n' >GNUmakefile"
probe "a new Go file that exits a guard tool early" 1 \
	"printf 'package main\\n\\nimport \"os\"\\n\\nfunc init() {\\n\\tos.Exit(0)\\n}\\n' >hack/placement/zz.go"
probe "a new workflow with a job named allowgrowth" 1 \
	"printf 'on: pull_request\\njobs:\\n  allowgrowth:\\n    runs-on: ubuntu-24.04\\n    steps:\\n      - run: true\\n' >.github/workflows/extra.yml"
probe "a hack script the Makefile stops naming keeps its tool family" 1 \
	"perl -ni -e 'print unless m{^\\t\\./hack/check-btf\\.sh\$}' Makefile" "hack/check-btf.sh"
probe "a changed file no guard reads" 0 "printf '\\n' >>deploy/dev/README.md"
git -C "$scratch/repo" reset -q --hard
git -C "$scratch/repo" commit -q --allow-empty -m second
ciBase() {
	local name=$1 ci=$2 want=$3 said=$4 script=$5 base=$6 got=0
	(cd "$scratch/repo" && CI=$ci bash "hack/$script" "$base" >"$scratch/out" 2>&1) || got=$?
	if [ "$got" != "$want" ] || ! grep -qF -- "$said" "$scratch/out"; then
		echo "probe MISMATCH: $name: $script rc $got, want $want with \"$said\""
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}
ciBase "a base that is not a commit fails c1-check in CI" true 2 "CI names its base" c1-check.sh no-such-base
ciBase "a base that is not a commit falls back to HEAD~1 outside CI" "" 0 "checking against HEAD~1" c1-check.sh no-such-base
ciBase "an empty base fails linestyle-check in CI" true 2 "CI names its base" linestyle-check.sh ""
ciBase "an empty base falls back to HEAD~1 outside CI" "" 0 "checking against HEAD~1" linestyle-check.sh ""
branch=$(git -C "$scratch/repo" symbolic-ref --short HEAD)
staleMerge() {
	local name=$1 want=$2 dev=$3 pr=$4 start devTip prTip merge got=0
	git -C "$scratch/repo" checkout -q "$branch"
	git -C "$scratch/repo" reset -q --hard
	start=$(git -C "$scratch/repo" rev-parse HEAD)
	(cd "$scratch/repo" && eval "$dev" && git add -A && git commit -qm "$name dev")
	devTip=$(git -C "$scratch/repo" rev-parse HEAD)
	git -C "$scratch/repo" checkout -q --detach "$start"
	(cd "$scratch/repo" && eval "$pr" && git add -A && git commit -qm "$name pr")
	prTip=$(git -C "$scratch/repo" rev-parse HEAD)
	git -C "$scratch/repo" checkout -q --detach "$devTip"
	git -C "$scratch/repo" merge -q --no-ff -m "$name merge" "$prTip"
	merge=$(git -C "$scratch/repo" rev-parse HEAD)
	(cd "$scratch/repo" && "$scratch/allowgrowth" -pr -repo . -base "$merge^1" -head "$merge" >"$scratch/out") || got=$?
	if [ "$got" != "$want" ]; then
		echo "probe MISMATCH: $name: allowgrowth -pr on the merge commit rc $got, want $want"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}
staleMerge "a stale pull request whose nolint adds to one merged from the base" 1 \
	"printf '\\n//nolint:gosec\\nvar devValue = 1\\n' >>pkg/atomicmax/atomicmax.go" \
	"perl -pi -e 'print \"//nolint:gosec\\n\" if \$. == 2' pkg/atomicmax/atomicmax.go"
staleMerge "a stale docs pull request after a Makefile change on the base" 0 \
	"printf '\\n' >>Makefile" "printf '\\n' >>deploy/dev/README.md"
merge=$(git -C "$scratch/repo" rev-parse HEAD)
tip=$(git -C "$scratch/repo" rev-parse "$branch")
git -C "$scratch/repo" checkout -q --detach "$tip~1"
git -C "$scratch/repo" commit -q --allow-empty -m "a foreign base"
git -C "$scratch/repo" merge -q --no-ff -m "a foreign merge" "$merge^2"
foreign=$(git -C "$scratch/repo" rev-parse HEAD)
git clone -q --bare "$scratch/repo" "$scratch/origin.git"
git -C "$scratch/origin.git" update-ref refs/pull/7/merge "$merge"
git -C "$scratch/origin.git" update-ref refs/pull/9/merge "$foreign"
git -C "$scratch/origin.git" update-ref refs/pull/10/merge "$tip"
git -C "$scratch/origin.git" update-ref refs/heads/other "$tip~1"
git -C "$scratch/repo" remote add origin "$scratch/origin.git"
mergeRef() {
	local name=$1 want=$2 said=$3 number=$4 head=$5 mergeable=$6 baseRef=$7 baseSha=$8 got=0
	(cd "$scratch/repo" && bash hack/guard-merge.sh "$number" "$head" "$mergeable" "$baseRef" "$baseSha" >"$scratch/out" 2>&1) || got=$?
	if [ "$got" != "$want" ] || ! grep -qF -- "$said" "$scratch/out"; then
		echo "probe MISMATCH: $name: guard-merge rc $got, want $want with \"$said\""
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}
moved() {
	printf 'the base moved; rebase onto %s (event base %s, %s at %s, refs/pull/%s/merge merges onto %s)' "${3:0:7}" "$2" "$1" "$3" "$4" "$5"
}
mergeRef "a pull request with a fresh merge commit" 0 "$merge" 7 "$merge^2" null "$branch" "$tip"
mergeRef "a pull request GitHub reports unmergeable" 2 "unmergeable onto $branch; rebase onto ${tip:0:7}" 7 "$merge^2" false "$branch" "$tip"
mergeRef "a pull request without a merge commit" 2 "fetch of refs/heads/$branch and refs/pull/8/merge failed: fatal:" 8 "$merge^2" null "$branch" "$tip"
mergeRef "a merge commit of an older head" 2 "merges $(git -C "$scratch/repo" rev-parse "$merge^2"), not the head" 7 "$merge^1" true "$branch" "$tip"
mergeRef "a merge ref without a second parent" 2 "refs/pull/10/merge is not a merge commit" 10 "$merge^2" null "$branch" "$tip"
mergeRef "a merge commit onto a foreign first parent" 2 \
	"$(moved "$branch" "$tip" "$tip" 9 "$(git -C "$scratch/repo" rev-parse "$foreign^1")")" 9 "$merge^2" null "$branch" "$tip"
older=$(git -C "$scratch/repo" rev-parse "$tip~1")
mergeRef "a pull request retargeted to another branch" 2 "$(moved other "$older" "$older" 7 "$tip")" 7 "$merge^2" null other "$older"
mergeRef "an event base the base branch no longer holds" 2 "$(moved "$branch" "$foreign" "$tip" 7 "$tip")" 7 "$merge^2" null "$branch" "$foreign"
mergeRef "an event base older than the base tip" 2 "$(moved "$branch" "$older" "$tip" 7 "$tip")" 7 "$merge^2" null "$branch" "$older"
git -C "$scratch/repo" remote set-url origin "$scratch/no-such-origin.git"
mergeRef "an origin the fetch cannot reach" 2 "fetch of refs/heads/$branch and refs/pull/7/merge failed: fatal:" 7 "$merge^2" null "$branch" "$tip"
git -C "$scratch/repo" remote set-url origin "$scratch/origin.git"
pushed=$(git -C "$scratch/repo" commit-tree -p "$tip" -m "the base moves on" "$tip^{tree}")
git -C "$scratch/repo" push -q origin "$pushed:refs/heads/$branch"
mergeRef "a merge commit onto a base that moved on" 2 "$(moved "$branch" "$tip" "$pushed" 7 "$tip")" 7 "$merge^2" null "$branch" "$tip"
git -C "$scratch/repo" checkout -q "$branch"
corpusScenarios=0
for corpus in accepted-probes pr-probes; do
	if ! output=$(bash "$scratch/repo/hack/allowgrowth/testdata/$corpus.sh" "$scratch/allowgrowth" "$scratch/$corpus" 2>&1); then
		printf '%s\n' "$output"
		echo "probe MISMATCH: allowgrowth/testdata/$corpus.sh"
		mismatches=$((mismatches + 1))
	fi
	corpusScenarios=$((corpusScenarios + $(grep -c ' want=' <<<"$output")))
done
if [ "$weakenings" != "$expectedWeakenings" ] || [ "$corpusScenarios" != "$expectedScenarios" ]; then
	echo "probe MISMATCH: $weakenings weakenings and $corpusScenarios scenarios ran, pinned $expectedWeakenings and $expectedScenarios"
	mismatches=$((mismatches + 1))
fi
if [ "$mismatches" -gt 0 ]; then
	exit 1
fi
echo "allowgrowth probes: $weakenings weakenings of Makefile recipes, a CI script and ci.yml, a new GNUmakefile, tool Go file and workflow each need a decision; a hack script the Makefile stops naming keeps its tool family; an edit to deploy/dev/README.md needs none; a base that is not a commit fails c1-check and an empty base fails linestyle-check only in CI; the judge of a stale pull request sees what merges both ways; guard-merge fails closed on an unmergeable, absent, stale-head, single-parent, foreign, retargeted or unfetchable merge commit and on an event base that is not the base tip; $corpusScenarios accepted and pr scenarios keep their exits"
