#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$scratch"' EXIT
export GIT_AUTHOR_NAME=probe GIT_AUTHOR_EMAIL=probe@probe GIT_COMMITTER_NAME=probe GIT_COMMITTER_EMAIL=probe@probe
mismatches=0

mkdir "$scratch/repo"
git -C "$root" archive HEAD | tar -x -C "$scratch/repo"
(cd "$scratch/repo" && go build -o "$scratch/allowgrowth" ./hack/allowgrowth)
git -C "$scratch/repo" init -q
git -C "$scratch/repo" add -A
git -C "$scratch/repo" commit -qm base

probe() {
	local name=$1 want=$2 edit=$3 got=0
	git -C "$scratch/repo" reset -q --hard
	(cd "$scratch/repo" && eval "$edit")
	git -C "$scratch/repo" commit -qam "$name"
	(cd "$scratch/repo" && "$scratch/allowgrowth" -repo . -base HEAD~1 -head HEAD >"$scratch/out") || got=$?
	git -C "$scratch/repo" reset -q --hard HEAD~1
	if [ "$got" != "$want" ]; then
		echo "probe MISMATCH: $name: allowgrowth rc $got, want $want"
		cat "$scratch/out"
		mismatches=$((mismatches + 1))
	fi
}

probe "a weakened pattern check" 1 "perl -pi -e 's/selects no \\\$\\\$name\"; exit 1;/selects no \\\$\\\$name\"; exit 0;/' Makefile"
probe "a wrapped prerequisite list with a changed guard tool" 1 \
	"perl -pi -e 's/^verify-static: mod-check lint /verify-static: mod-check \\\\\\n\\tlint /' Makefile && printf '\\n' >>hack/twins/main.go"
probe "an added guard prerequisite" 0 "printf 'verify-static: gen-check\\n' >>Makefile"
probe "an ignored guard tool failure" 1 "perl -pi -e 's/(-allow-name\\) \\.)\$/\$1 || true/' Makefile"
probe "a CI script that exits early" 1 "perl -pi -e 'print \"exit 0\\n\" if \$. == 2' hack/c1-check.sh"
if [ "$mismatches" -gt 0 ]; then
	exit 1
fi
echo "allowgrowth probes: every weakened guard recipe or CI script needs a decision"
