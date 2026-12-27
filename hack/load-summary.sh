#!/usr/bin/env bash
set -euo pipefail

if (($# != 1)); then
	echo "usage: $0 <output directory of load-scenario.sh>" >&2
	exit 2
fi
results="$1"

ending() {
	local code
	code="$(cat "$results/$1.exit" 2>/dev/null || echo none)"
	case "$code" in
	none) echo "the job was stopped in this run" ;;
	124) echo "cut, the run took too long" ;;
	137) echo "the run was killed" ;;
	0) ;;
	*) echo "exit code $code, see the log of the job" ;;
	esac
}

table_row() {
	[[ -s "$1/result.json" ]] && jq -r --arg name "${1##*/}" --arg ending "$2" '
		"| " + ([$name, (if .passed | not then "NO: " + .failed elif $ending == "" then "yes" else "NO: the count is right, but " + $ending end),
		.requests, .unknown, .unsent, .spans_per_second, .mb_per_second, .p50_ms, .p99_ms, .program_cpus, .spans_per_cpu_second,
		.nats_cpus, .generator_cpus, .lag_growth_per_second, .drain_seconds, .retries, .evicted,
		(if .limiting == [] then "nothing, the asked rate was reached" else .limiting | join(", ") end)]
		| map(. // "not measured" | tostring) | join(" | ")) + " |"' "$1/result.json" 2>/dev/null
}

rows() {
	local name ending
	while read -r name; do
		ending="$(ending "$name")"
		table_row "$results/$name" "$ending" || echo "| $name | NO: no result, ${ending:-although the exit code is 0} |"
	done <"$results/runs.txt"
}

outside_edges() {
	local name
	while read -r name; do
		jq -r --arg name "$name" '.outside[]
			| "- \($name): \(.edge) shows \(.shown) calls, \(.sent) were sent"' "$results/$name/result.json" 2>/dev/null || true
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
