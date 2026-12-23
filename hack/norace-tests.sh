#!/usr/bin/env bash
set -euo pipefail

testFiles='{{range .TestGoFiles}}{{$.ImportPath}} {{$.Dir}}/{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{$.ImportPath}} {{$.Dir}}/{{.}}{{"\n"}}{{end}}'
sampler=StartPeakSampler

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

tests_only_without_race() {
	go list -f "$testFiles" ./... | sort >"$scratch/plain"
	go list -race -f "$testFiles" ./... | sort >"$scratch/race"
	comm -23 "$scratch/plain" "$scratch/race" >"$scratch/files"
	local package file
	while read -r package file; do
		sed -n -E "s#^func ((Test|Fuzz|Example)[A-Za-z0-9_]*)\(.*#$package \1 $file#p" "$file"
	done <"$scratch/files" | sort
}

run_package() {
	local package=$1 names files output name status=0
	names=$(awk -v package="$package" '$1 == package {print $2}' "$scratch/found")
	files=$(awk -v package="$package" '$1 == package {print $3}' "$scratch/found" | sort -u)
	local settings=()
	if xargs grep -q "$sampler" <<<"$files"; then
		settings=(GODEBUG=gcstoptheworld=1)
	fi
	output=$(env ${settings[@]+"${settings[@]}"} go test -count=1 -v -run "^($(paste -sd '|' - <<<"$names"))\$" "$package" 2>&1) || status=1
	for name in $names; do
		if ! grep -q "^--- PASS: $name " <<<"$output"; then
			echo "norace-tests: $name of $package did not pass"
			status=1
		fi
	done
	if grep -qE '^ *--- SKIP: ' <<<"$output"; then
		echo "norace-tests: a test of $package was skipped"
		status=1
	fi
	if ((status != 0)); then
		printf '%s\n' "$output"
		return 1
	fi
	grep -E '^(--- PASS|ok)' <<<"$output"
}

tests_only_without_race >"$scratch/found"
if [[ ! -s "$scratch/found" ]]; then
	echo "norace-tests: no test is compiled only without -race"
	exit 1
fi
failed=0
while read -r package; do
	run_package "$package" </dev/null || failed=1
done < <(awk '{print $1}' "$scratch/found" | sort -u)
exit "$failed"
