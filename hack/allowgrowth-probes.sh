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

probe "a weakened pattern check" 1 "perl -pi -e 's/selects no \\\$\\\$name\"; exit 1;/selects no \\\$\\\$name\"; exit 0;/' Makefile"
probe "a wrapped prerequisite list with a changed guard tool" 1 \
	"perl -pi -e 's/^verify-static: mod-check lint /verify-static: mod-check \\\\\\n\\tlint /' Makefile && printf '\\n' >>hack/twins/main.go"
probe "an added guard prerequisite" 1 "printf 'verify-static: gen-check\\n' >>Makefile"
probe "an ignored guard tool failure" 1 "perl -pi -e 's/(-allow-name\\) \\.)\$/\$1 || true/' Makefile"
probe "an ignore-errors prefix inside a define" 1 "perl -pi -e 's/^\\t\\@listed=/\\t-\\@listed=/' Makefile"
probe "an ignore-errors prefix through a variable" 1 \
	"perl -pi -e 's/^(\\t)(\\\$\\(GOLANGCI_LINT\\) run)/\$1\\\$(IGNORE)\$2/; print \"IGNORE := -\\n\" if \$. == 1' Makefile"
probe "an exported GOFLAGS" 1 "perl -pi -e 'print \"export GOFLAGS := -run=^\\\$\\\$\\n\" if \$. == 1' Makefile"
probe "a double-colon rule that ignores the check" 1 \
	"printf 'shutdown-tests-check::\\n\\t@true || true\\n' >>Makefile"
probe "a recipe skipped on GitHub Actions" 1 "perl -pi -e 's/^(lint: .*)\$/ifdef GITHUB_ACTIONS\\nlint:\\n\\t\\@true\\nelse\\n\$1/; s/^(\\t\\@if command -v shellcheck.*)\$/\$1\\nendif/' Makefile"
probe "a CI script that exits early" 1 "perl -pi -e 'print \"exit 0\\n\" if \$. == 2' hack/c1-check.sh"
probe "a job-level if false in CI" 1 "perl -pi -e 's/^(    runs-on: ubuntu-24.04)\$/    if: false\\n\$1/ if \$. < 20' .github/workflows/ci.yml"
probe "a continue-on-error in CI" 1 "perl -pi -e 's/^(    runs-on: ubuntu-24.04)\$/    continue-on-error: true\\n\$1/ if \$. < 20' .github/workflows/ci.yml"
probe "a CI that drops its pull_request trigger" 1 "perl -ni -e 'print unless /^  pull_request:\$/' .github/workflows/ci.yml"
probe "a CI on pull_request_target" 1 "perl -pi -e 's/^  pull_request:\$/  pull_request_target:/' .github/workflows/ci.yml"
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
	local name=$1 ci=$2 want=$3 got=0
	(cd "$scratch/repo" && CI=$ci bash hack/c1-check.sh no-such-base HEAD >"$scratch/out" 2>&1) || got=$?
	if [ "$got" != "$want" ]; then
		echo "probe MISMATCH: $name: c1-check rc $got, want $want"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}
ciBase "a base that is not a commit fails in CI" true 2
ciBase "a base that is not a commit falls back to HEAD~1 outside CI" "" 0
branch=$(git -C "$scratch/repo" symbolic-ref --short HEAD)
staleMerge() {
	local name=$1 want=$2 dev=$3 pr=$4 start devTip prTip got=0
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
git clone -q --bare "$scratch/repo" "$scratch/origin.git"
git -C "$scratch/origin.git" update-ref refs/pull/7/merge "$merge"
git -C "$scratch/repo" remote add origin "$scratch/origin.git"
mergeRef() {
	local name=$1 want=$2 number=$3 head=$4 mergeable=$5 got=0
	(cd "$scratch/repo" && bash hack/guard-merge.sh "$number" "$head" "$mergeable" >"$scratch/out" 2>&1) || got=$?
	if [ "$got" != "$want" ]; then
		echo "probe MISMATCH: $name: guard-merge rc $got, want $want"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}
mergeRef "a pull request with a fresh merge commit" 0 7 "$merge^2" null
mergeRef "a pull request GitHub reports unmergeable" 2 7 "$merge^2" false
mergeRef "a pull request without a merge commit" 2 8 "$merge^2" null
mergeRef "a merge commit of an older head" 2 7 "$merge^1" true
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
if [ "$mismatches" -gt 0 ]; then
	exit 1
fi
echo "allowgrowth probes: 14 weakenings of Makefile recipes, a CI script and ci.yml, a new GNUmakefile, tool Go file and workflow each need a decision; a hack script the Makefile stops naming keeps its tool family; an edit to deploy/dev/README.md needs none; a base that is not a commit fails c1-check only in CI; the judge of a stale pull request sees what merges both ways; guard-merge fails closed on an absent, stale or unmergeable merge commit; $corpusScenarios accepted and pr scenarios keep their exits"
