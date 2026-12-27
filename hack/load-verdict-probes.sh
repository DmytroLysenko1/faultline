#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
cases="$(mktemp -d "${TMPDIR:-/tmp}/load-verdict.XXXXXX")"
trap 'rm -rf "$cases"' EXIT
broken=0

correct_run() {
	local dir="$1"
	mkdir -p "$dir"
	cat >"$dir/run.json" <<'JSON'
{"roles":"all","nodes":1,"protocol":"grpc","gzip":true,"rate":0,"workers":4,"faults":"20:kill-all","injected":"kill-all","drain_seconds":1,"stopped":"","expect":"retries"}
JSON
	cat >"$dir/load.json" <<'JSON'
{"measured_from_ms":1000,"measured_to_ms":3000,"spans_per_request":10,"bytes_per_request":1000,"requests":10,"unknown":2,"refused":0,"retries":3,"rejected_spans":0,"spans":100,"observed":80,"unknown_observed":16,"matched":30,"measured_requests":10,"late":1,"p50_ms":1,"p99_ms":2,"answers":{"Unavailable":3},
"edges":[{"source":"a","target":"b","calls":20,"unknown_calls":0},{"source":"c","target":"d","calls":10,"unknown_calls":4}]}
JSON
	cat >"$dir/graph.json" <<'JSON'
{"nodes":[{"id":"a"},{"id":"b"},{"id":"c"},{"id":"d"}],"edges":[{"target_index":1,"calls":"20"},{"source_index":2,"target_index":3,"calls":"12"}]}
JSON
	cat >"$dir/processor-stats.json" <<'JSON'
{"final":true,"pairing":{"observed":88,"matched":32,"duplicate":4,"unpairable":10,"evicted":0,"expired":5,"pending":5},"graph":{"calls_total":32},"feed":{"dead_lettered":0}}
JSON
	cp "$dir/processor-stats.json" "$dir/ingester-stats.json"
	printf '1000\t0\t10\n2000\t1\t10\n4000\t0\t10\n' >"$dir/lag.tsv"
	: >"$dir/samples.tsv"
}

probe() {
	local name="$1" wanted="$2" file="$3" change="$4" said code=0 state=ok
	local dir="$cases/${name// /-}"
	correct_run "$dir"
	case "$change" in
	empty) : >"$dir/$file" ;;
	remove) rm "$dir/$file" ;;
	*) jq "$change" "$dir/$file" >"$dir/new" && mv "$dir/new" "$dir/$file" ;;
	esac
	said="$(hack/load-verdict.sh "$dir" 2>/dev/null)" || code=$?
	[[ -n "$said" ]] || said="no result"
	if [[ "$said" != "$wanted" ]] || { [[ "$wanted" == "true " ]] && ((code != 0)); } ||
		{ [[ "$wanted" != "true " ]] && ((code == 0)); }; then
		state="BROKEN, wanted $wanted"
		broken=1
	fi
	printf '%s | %s | exit %d | %s\n' "$name" "$said" "$code" "$state"
}

set_edge() {
	echo ".edges[$1].calls = \"$2\""
}

probe "correct run with unknown requests" "true " run.json .
probe "nothing unknown and exact" "true " load.json '.unknown = 0 | .unknown_observed = 0 | .observed = 88 | .edges[1] |= (.calls = 12 | .unknown_calls = 0)'
probe "one call lost unknown elsewhere" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 0 19)"
probe "one call doubled unknown elsewhere" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 0 21)"
probe "more than the unknown allow" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 1 15)"
probe "less than confirmed" "false edges=wrong, nothing_after_export=wrong" graph.json "$(set_edge 1 9)"
probe "lost on one edge doubled on another" "false edges=wrong" graph.json "$(set_edge 0 19) | $(set_edge 1 13)"
probe "edge never sent" "false edges=wrong" graph.json '.edges[1].calls = "11" | .edges += [{"source_index":1,"target_index":3,"calls":"1"}]'
probe "edge missing from the graph" "false edges=wrong, nothing_after_export=wrong" graph.json 'del(.edges[0])'
probe "call added after the export" "false nothing_after_export=wrong" processor-stats.json '.graph.calls_total = 33'
probe "span lost" "false observed=wrong" processor-stats.json '.pairing.observed = 79 | .pairing.duplicate = 0 | .pairing.pending = 0'
probe "span counted twice" "false observed=wrong" processor-stats.json '.pairing.observed = 97 | .pairing.duplicate = 13'
probe "pairing does not add up" "false pairing=wrong" processor-stats.json '.pairing.expired = 6'
probe "a pairing counter is missing" "false pairing=no data" processor-stats.json 'del(.pairing.expired)'
probe "no processor stats" "false observed=no data, pairing=no data, final_stats=no data, nothing_after_export=no data, dead_letters=no data" processor-stats.json empty
probe "stats are not the last ones" "false final_stats=wrong" processor-stats.json '.final = false'
probe "no dead letter counter" "false dead_letters=no data" processor-stats.json 'del(.feed)'
probe "a dead letter" "false dead_letters=wrong" processor-stats.json '.feed.dead_lettered = 1'
probe "empty graph file" "false edges=no data, nothing_after_export=no data" graph.json empty
probe "no graph file" "no result" graph.json remove
probe "no edges expected" "false edges=no data" load.json '.edges = []'
probe "unknown calls not reported" "false edges=no data" load.json 'del(.edges[0].unknown_calls)'
probe "nothing confirmed" "false sent=wrong" load.json '.requests = 0 | .spans = 0'
probe "refused for good" "false accepted_whole=wrong" load.json '.refused = 1'
probe "queue never read" "false queue_empty=no data" lag.tsv empty
probe "a process died" "false stayed_up=wrong" run.json '.stopped = "nats-0"'
probe "a fault was not made" "false faults=wrong" run.json '.injected = ""'
probe "the fault was not felt" "false provoked=wrong" load.json '.retries = 0'
probe "no refusals in the refusals case" "false provoked=wrong" run.json '.expect = "refusals"'

measured() {
	local name="$1" wanted="$2" rate="$3" program="$4" roles="${5:-all}" said
	local dir="$cases/${name// /-}"
	correct_run "$dir"
	jq --arg roles "$roles" ".rate = $rate | .roles = \$roles" "$dir/run.json" >"$dir/new" && mv "$dir/new" "$dir/run.json"
	printf '1000\t0\t10\n2000\t0\t10\n3000\t0\t10\n4000\t0\t10\n' >"$dir/lag.tsv"
	{
		printf '%b' "$program"
		printf '1000\tnats-0\t0\t1\t1048576\t0\t0\t0\n3000\tnats-0\t200000\t1\t1048576\t0\t0\t0\n'
		printf '1000\tgenerator\t0\t1\t1048576\t0\t0\t0\n3000\tgenerator\t400000\t1\t1048576\t0\t0\t0\n'
	} >"$dir/samples.tsv"
	hack/load-verdict.sh "$dir" >/dev/null || true
	said="$(jq -r '"\(.program_cpus) CPUs, \(.units.all.peak_mib) MiB, \(.units.all.written_mib_s) MiB/s written, stopped by: \(.limiting | join(", "))"' "$dir/result.json")"
	state=ok
	if [[ "$said" != "$wanted" ]]; then
		state="BROKEN, wanted $wanted"
		broken=1
	fi
	printf '%s | %s | %s\n' "$name" "$said" "$state"
}

mib=1048576
restarted="1000\tall\t5000000\t1\t$((300 * mib))\t$((8 * mib))\t0\t0\n2000\tall\t6000000\t1\t$((400 * mib))\t$((10 * mib))\t0\t0\n2500\tall\t400000\t1\t$((90 * mib))\t$mib\t0\t0\n3000\tall\t1000000\t1\t$((100 * mib))\t$((2 * mib))\t0\t0\n"
steady="1000\tall\t0\t1\t$mib\t0\t0\t0\n3000\tall\t3200000\t1\t$mib\t0\t0\t0\n"
full="1000\tall\t0\t1\t$mib\t0\t0\t0\n3000\tall\t3800000\t1\t$mib\t0\t0\t0\n"
unread="1000\tall\t\t1\t\t0\t0\t0\n3000\tall\t\t1\t\t0\t0\t0\n"
measured "counters start again after a restart" "1 CPUs, 400 MiB, 2 MiB/s written, stopped by: " 5 "$restarted"
measured "the asked rate was reached" "1.6 CPUs, 1 MiB, 0 MiB/s written, stopped by: " 5 "$steady"
measured "the asked rate was missed without a known reason" "1.6 CPUs, 1 MiB, 0 MiB/s written, stopped by: limit not identified" 1000 "$steady"
measured "as fast as possible without a known reason" "1.6 CPUs, 1 MiB, 0 MiB/s written, stopped by: limit not identified" 0 "$steady"
measured "the asked rate was missed on a full CPU" "1.9 CPUs, 1 MiB, 0 MiB/s written, stopped by: program CPU" 1000 "$full"
measured "counters that were not read" "null CPUs, null MiB, 0 MiB/s written, stopped by: program CPU not measured, limit not identified" 1000 "$unread"
measured "one of two processes was not measured" "null CPUs, null MiB, null MiB/s written, stopped by: program CPU not measured, ingester CPU" 5 "${steady//all/ingester}" apart
measured "two processes are added up" "3.2 CPUs, null MiB, null MiB/s written, stopped by: program CPU, ingester CPU, processor CPU" 5 "${steady//all/ingester}${steady//all/processor}" apart

placed() {
	local name="$1" wanted="$2" machine="$3" said state=ok
	said="$(printf '%b' "$machine" | hack/load-cpus.sh 2>/dev/null | tr '\t' ' ')" || said="refused"
	if [[ "$said" != "$wanted" ]]; then
		state="BROKEN, wanted $wanted"
		broken=1
	fi
	printf '%s | %s | %s\n' "$name" "$said" "$state"
}

placed "two cores halves 0 2 and 1 3" "0,2 0 2 1 3 ingester and processor share core 0; NATS and generator share core 1" '# CPU,Core\n0,0\n1,1\n2,0\n3,1\n'
placed "two cores halves side by side" "0,1 0 1 2 3 ingester and processor share core 0; NATS and generator share core 1" '0,0\n1,0\n2,1\n3,1\n'
placed "four cores without halves" "0,1 0 1 2 3 no two of them share a core" '0,0\n1,1\n2,2\n3,3\n'
placed "four cores with halves" "0,4 0 4 1 2 ingester and processor share core 0" '0,0\n1,1\n2,2\n3,3\n4,0\n5,1\n6,2\n7,3\n'
placed "the only whole core is the last" "2,3 2 3 0 1 ingester and processor share core 2" '0,0\n1,1\n2,2\n3,2\n'
placed "one core for all" "0,1 0 1 2 3 ingester and processor share core 0; program and NATS share core 0; program and generator share core 0; NATS and generator share core 0" '0,0\n1,0\n2,0\n3,0\n'
placed "too few CPUs" "refused" '0,0\n1,0\n'
exit "$broken"
