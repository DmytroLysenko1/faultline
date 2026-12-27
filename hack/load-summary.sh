#!/usr/bin/env bash
set -euo pipefail

if (($# != 1)); then
	echo "usage: $0 <output directory of load-scenario.sh>" >&2
	exit 2
fi
results="$1"

without_result() {
	local code
	code="$(cat "$results/$1.exit" 2>/dev/null || echo none)"
	case "$code" in
	none) echo "the job was stopped in this run" ;;
	124 | 137) echo "cut, the run took too long" ;;
	*) echo "no result, exit code $code, see the log of the job" ;;
	esac
}

rows() {
	local name file
	while read -r name; do
		file="$results/$name/result.json"
		if [[ ! -s "$file" ]]; then
			echo "| $name | NO: $(without_result "$name") |"
			continue
		fi
		jq -r --arg name "$name" '
			"| " + ([$name, (if .passed then "yes" else "NO: " + .failed end),
			.requests, .unknown, .unsent, .spans_per_second, .mb_per_second, .p50_ms, .p99_ms, .program_cpus, .spans_per_cpu_second,
			.nats_cpus, .generator_cpus, .lag_growth_per_second, .drain_seconds, .retries, .evicted,
			(if .limiting == [] then "nothing, the asked rate was reached" else .limiting | join(", ") end)]
			| map(. // "not measured" | tostring) | join(" | ")) + " |"' "$file"
	done <"$results/runs.txt"
}

outside_edges() {
	local name file
	while read -r name; do
		file="$results/$name/result.json"
		[[ ! -s "$file" ]] || jq -r --arg name "$name" '.outside[]
			| "- \($name): \(.edge) shows \(.shown) calls, allowed \(.least) to \(.most)"' "$file"
	done <"$results/runs.txt" | awk 'NR <= 100 { print } END { if (NR > 100) print "- and " NR - 100 " more, see result.json of the runs" }'
}

# shellcheck disable=SC2016
printf '```\n%s\n```\n\n' "$(cat "$results/about.txt" 2>/dev/null || echo "the job ended before it began")"
if [[ -s "$results/runs.txt" ]]; then
	echo "| run | right | confirmed requests | unknown requests | requests not sent in time | spans/s | MB/s | p50 ms | p99 ms | program CPUs | spans per CPU second | NATS CPUs | generator CPUs | lag growth, records/s | drain s | retries | halves evicted | stopped by |"
	echo "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
	rows
	printf '\nWith an asked rate p50 and p99 count from the moment a request was due, without one from the moment it was sent.\n\n'
	outside_edges
fi
if [[ -s "$results/not-compared.txt" ]]; then
	printf '\nNot compared:\n\n'
	sed 's/^/- /' "$results/not-compared.txt"
fi
if [[ -s "$results/benchstat.txt" ]]; then
	# shellcheck disable=SC2016
	printf '\n```\n%s\n```\n' "$(cat "$results/benchstat.txt")"
fi
[[ -f "$results/finished" ]] || printf '\n**The job was stopped before its end: what would come next is missing here.**\n'
