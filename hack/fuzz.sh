#!/usr/bin/env bash
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"
cd "$here/.."

fuzztime="${FUZZTIME:-60s}"

while read -r file name; do
	package="./$(dirname "$file")"
	printf 'fuzz: %s %s for %s\n' "$package" "$name" "$fuzztime" >&2
	go test -run='^$' -fuzz="^${name}\$" -fuzzminimizetime 1x -fuzztime="$fuzztime" "$package"
done < <(grep -rEo --include="*$test_suffix" '^func Fuzz[A-Za-z0-9_]+' . |
	sed -E 's|^\./||; s|:func | |' | sort)
