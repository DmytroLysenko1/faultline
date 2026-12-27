#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=hack/load-probes-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/load-probes-lib.sh" "$@"

changed_run() {
	local file change
	dir="$cases/${1// /-}"
	shift
	mkdir "$dir"
	cp "$fixture"/*.json "$fixture"/*.tsv "$dir"
	cp "$dir/stats.json" "$dir/processor-stats.json"
	mv "$dir/stats.json" "$dir/ingester-stats.json"
	while (($# > 0)); do
		file="$dir/$1" change="$2"
		shift 2
		case "$change" in
		empty) : >"$file" ;;
		remove) rm "$file" ;;
		'rows '*) printf '%b' "${change#rows }" >"$file" ;;
		*) jq "$change" "$file" >"$dir/new" && mv "$dir/new" "$file" ;;
		esac
	done
}

verdict() {
	local name="$1" wanted="$2" got code=0
	chosen "$name" || return 0
	shift 2
	changed_run "$name" "$@"
	got="$(hack/load-verdict.sh "$dir" 2>"$dir/stderr")" || code=$?
	if [[ -z "$got" ]]; then
		got="no result, $(grep -o 'graph\.json' "$dir/stderr" | sort -u) is named"
	fi
	said "$name" "$wanted, passes: $([[ "$wanted" == "true " ]] && echo yes || echo no)" "$got, passes: $( ((code == 0)) && echo yes || echo no)"
}

used() {
	local name cpu io_wait
	printf 'rows '
	while (($# > 0)); do
		IFS=: read -r name cpu io_wait <<<"$1"
		printf '1000\\t%s\\t0\\t1\\t1\\t0\\t0\\t0\\n3000\\t%s\\t%s\\t1\\t1\\t0\\t0\\t%s\\n' "$name" "$name" "$cpu" "${io_wait:-0}"
		shift
	done
}

limits() {
	local name="$1" wanted="$2"
	chosen "$name" || return 0
	shift 2
	changed_run "$name" "$@"
	hack/load-verdict.sh "$dir" >/dev/null || true
	said "$name" "$wanted" "$(jq -r '"\(.program_cpus) CPUs, stopped by: \(.limiting | join(", "))"' "$dir/result.json")"
}

set_edge() {
	echo ".edges[$1].calls = \"$2\""
}

verdict "correct run with unknown requests" "true "
if chosen; then
	said "every number of the report" "" "$(jq -S . "$dir/result.json" | diff <(jq -S . "$report") - || true)"
fi
verdict "nothing unknown and exact" "true " load.json '.unknown = 0 | .unknown_observed = 0 | .observed = 88 | .edges[1] |= (.calls = 12 | .unknown_calls = 0)'
verdict "one call lost unknown elsewhere" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 0 19)"
verdict "one call doubled unknown elsewhere" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 0 21)"
verdict "more than the unknown allow" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 1 15)"
verdict "less than confirmed" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 1 9)"
verdict "lost on one edge doubled on another" "false edges=wrong" graph.json "$(set_edge 0 19) | $(set_edge 1 13)"
if chosen; then
	said "a wrong edge is named with its room" "a -> b 19 20 20" "$(jq -r '[.outside[] | "\(.edge) \(.shown) \(.least) \(.most)"] | join(", ")' "$dir/result.json")"
fi
verdict "edge never sent" "false edges=wrong" graph.json '.edges[1].calls = "11" | .edges += [{"source_index":1,"target_index":3,"calls":"1"}]'
if chosen; then
	said "an edge that was never sent is named" "b -> d 1 0 0" "$(jq -r '.outside[] | "\(.edge) \(.shown) \(.least) \(.most)"' "$dir/result.json")"
fi
verdict "edge missing from the graph" "false edges=wrong, nothing_after_export=wrong" graph.json 'del(.edges[0])'
verdict "call added after the export" "false nothing_after_export=wrong" processor-stats.json '.graph.calls_total = 33'
verdict "span lost" "false observed=wrong" processor-stats.json '.pairing.observed = 79'
verdict "span counted twice" "false observed=wrong" processor-stats.json '.pairing.observed = 97'
verdict "no processor stats" "false observed=no data, final_stats=no data, nothing_after_export=no data" processor-stats.json empty
verdict "stats are not the last ones" "false final_stats=wrong" processor-stats.json '.final = false'
verdict "no ingester stats" "false final_stats=no data" ingester-stats.json empty
verdict "the ingester stats are not the last ones" "false final_stats=wrong" ingester-stats.json '.final = false'
verdict "a dead letter" "false dead_letters=wrong" lag.tsv 'rows 4000\t0\t1\n'
verdict "dead letters were not read" "false dead_letters=no data" lag.tsv 'rows 4000\t0\t-1\n'
verdict "empty graph file" "false edges=no data, nothing_after_export=no data" graph.json empty
verdict "no graph file" "no result, graph.json is named" graph.json remove
verdict "no edges expected" "false edges=no data" load.json '.edges = []'
verdict "unknown calls not reported" "false edges=no data" load.json 'del(.edges[0].unknown_calls)'
verdict "nothing confirmed" "false sent=wrong" load.json '.requests = 0'
verdict "nothing confirmed in the measured time" "false sent=wrong" load.json '.measured_requests = 0'
verdict "refused for good" "false accepted_whole=wrong" load.json '.refused = 1'
verdict "spans rejected in part" "false accepted_whole=wrong" load.json '.rejected_spans = 1'
verdict "unknown up to one for each connection and outage" "true " load.json '.unknown = 4'
verdict "one unknown more than that" "false unknown=wrong" load.json '.unknown = 5'
verdict "unknown without an outage" "false unknown=wrong" run.json '.outages = 0'
verdict "almost nothing was answered" "false unknown=wrong" load.json '.unknown = 100000'
verdict "queue never read" "false queue_empty=no data, dead_letters=no data" lag.tsv empty
verdict "the last read of the queue failed" "false queue_empty=no data" lag.tsv 'rows 4000\t-1\t0\n'
verdict "the queue is not empty" "false queue_empty=wrong" lag.tsv 'rows 3000\t0\t0\n4000\t1\t0\n'
verdict "a process died" "false stayed_up=wrong" run.json '.stopped = "nats-0"'
verdict "a fault was not made" "false faults=wrong" run.json '.injected = ""'
verdict "no request was sent again" "false provoked=wrong" load.json '.retries = 0'
verdict "nothing is expected of a run" "true " load.json '.retries = 0' run.json '.expect = ""'
verdict "an unknown expectation" "false provoked=no data" run.json '.expect = "retires"'
verdict "refusals over grpc" "true " run.json '.expect = "refusals"' load.json '.answers = {"ResourceExhausted": 1}'
verdict "refusals over http" "true " run.json '.expect = "refusals"' load.json '.answers = {"429": 1}'
verdict "no refusals in the refusals case" "false provoked=wrong" run.json '.expect = "refusals"'
verdict "an overload is felt" "true " run.json '.expect = "overload" | .rate = 1000'
verdict "an idle server in the overload case" "false provoked=wrong" run.json '.expect = "overload"'
verdict "a generator that is too slow is no overload" "false provoked=wrong" run.json '.expect = "overload" | .rate = 1000' samples.tsv "$(used generator:1900000)"
verdict "an overload with a generator nobody measured" "false provoked=no data" run.json '.expect = "overload" | .rate = 1000' samples.tsv empty

limits "the asked rate was reached" "1 CPUs, stopped by: "
limits "just under the asked rate" "1 CPUs, stopped by: limit not identified" run.json '.rate = 5.27'
limits "just near enough to the asked rate" "1 CPUs, stopped by: " run.json '.rate = 5.26'
limits "as fast as possible without a known reason" "1 CPUs, stopped by: limit not identified" run.json '.rate = 0'
limits "every process just under its limit" "1.8 CPUs, stopped by: " samples.tsv "$(used all:3600000:200000 nats-0:1800000 generator:1800000)"
limits "the program is full" "1.81 CPUs, stopped by: program CPU" samples.tsv "$(used all:3620000 nats-0:0 generator:0)" run.json '.rate = 1000'
limits "NATS is full" "0 CPUs, stopped by: NATS CPU" samples.tsv "$(used all:0 nats-0:1820000 generator:0)"
limits "the generator is full" "0 CPUs, stopped by: generator CPU" samples.tsv "$(used all:0 nats-0:0 generator:1820000)"
limits "the disk is slow" "0 CPUs, stopped by: disk" samples.tsv "$(used all:0 nats-0:0:220000 generator:0)"
limits "the program has three CPUs" "1.81 CPUs, stopped by: " samples.tsv "$(used all:3620000 nats-0:0 generator:0)" run.json '.bound_to.all = "0,2,4"'
limits "the queue grows by one record a second" "1 CPUs, stopped by: " lag.tsv 'rows 1000\t0\t0\n3000\t2\t0\n'
limits "the queue grows faster" "1 CPUs, stopped by: processor falls behind" lag.tsv 'rows 1000\t0\t0\n3000\t3\t0\n'
limits "the queue was read once" "1 CPUs, stopped by: queue not measured" lag.tsv 'rows 1000\t-1\t0\n3000\t3\t0\n'
limits "nothing was measured" "null CPUs, stopped by: program CPU not measured, NATS CPU not measured, generator CPU not measured, disk wait not measured" samples.tsv empty
apart='.program_units = ["ingester", "processor"]'
limits "one of two processes was not measured" "null CPUs, stopped by: program CPU not measured, processor CPU not measured, ingester CPU" run.json "$apart" samples.tsv "$(used nats-0:0 generator:0 ingester:1820000)"
limits "two processes are added up" "1.82 CPUs, stopped by: program CPU, ingester CPU, processor CPU" run.json "$apart" samples.tsv "$(used nats-0:0 generator:0 ingester:1820000 processor:1820000)"

placed() {
	chosen "$1" || return 0
	said "$1" "$2" "$(printf '%b' "$3" | hack/load-cpus.sh 2>&1 | tr '\t' ' ' || true)"
}

placed "two cores halves 0 2 and 1 3" "0,2 0 2 1 3 ingester and processor share core 0; NATS and generator share core 1" '# CPU,Core\n0,0\n1,1\n2,0\n3,1\n'
placed "two cores halves side by side" "0,1 0 1 2 3 ingester and processor share core 0; NATS and generator share core 1" '0,0\n1,0\n2,1\n3,1\n'
placed "four cores without halves" "0,1 0 1 2 3 no two of them share a core" '0,0\n1,1\n2,2\n3,3\n'
placed "four cores with halves" "0,4 0 4 1 2 ingester and processor share core 0" '0,0\n1,1\n2,2\n3,3\n4,0\n5,1\n6,2\n7,3\n'
placed "the only whole core is the last" "2,3 2 3 0 1 ingester and processor share core 2" '0,0\n1,1\n2,2\n3,2\n'
placed "one core for all" "0,1 0 1 2 3 ingester and processor share core 0; program and NATS share core 0; program and generator share core 0; NATS and generator share core 0" '0,0\n1,0\n2,0\n3,0\n'
placed "too few CPUs" "load-cpus: 4 CPUs are needed, the machine shows 2" '0,0\n1,0\n'
finish
