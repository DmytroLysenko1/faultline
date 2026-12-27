#!/usr/bin/env bash
set -euo pipefail

if (($# != 1)); then
	echo "usage: $0 <output directory of load-run.sh>" >&2
	exit 2
fi
out="$1"

rows() {
	jq -R 'split("\t") | map(if . == "" then null else tonumber? // . end)' "$1" | jq -cs .
}

jq -n \
	--slurpfile run "$out/run.json" --slurpfile load "$out/load.json" --slurpfile graph "$out/graph.json" \
	--slurpfile processor "$out/processor-stats.json" --slurpfile ingester "$out/ingester-stats.json" \
	--slurpfile samples <(rows "$out/samples.tsv") --slurpfile lag <(rows "$out/lag.tsv") '
	def between($from; $to): map(select(.[0] >= $from and .[0] <= $to));
	def growth($rows; $column): if ($rows | length) < 2 then null else ($rows | last[$column]) - ($rows | first[$column]) end;
	def counted($rows; $column): ($rows | map(.[$column])) as $counts
		| if ($counts | length) < 2 or any($counts[]; . == null) then null
		else reduce range(1; $counts | length) as $at (0;
			. + $counts[$at] - (if $counts[$at] < $counts[$at - 1] then 0 else $counts[$at - 1] end)) end;
	def seconds($rows): if ($rows | length) < 2 then null else (($rows | last[0]) - ($rows | first[0])) / 1000 end;
	def per($value; $by): if $value == null or $by == null or $by == 0 then null else $value / $by end;
	def checked($data; condition): if ($data | length) == 0 or any($data[]; . == null) then "no data"
		elif condition then "ok" else "wrong" end;
	def rounded($digits): if . == null then null else (. * pow(10; $digits) | round) / pow(10; $digits) end;
	def share($wait; $time): per(per($wait; 1000000); $time) | rounded(2);

	$run[0] as $run | $load[0] as $load | $graph[0] as $graph
	| ($processor[0] // {}) as $stats | ($ingester[0] // {}) as $front
	| $load.measured_from_ms as $from | $load.measured_to_ms as $to
	| ($load.measured_requests / (($to - $from) / 1000)) as $requests_per_second
	| ($requests_per_second * $load.spans_per_request) as $spans_per_second
	| ($samples[0] | group_by(.[1]) | map({
		key: .[0][1],
		value: (between($from; $to) as $in | seconds($in) as $time | {
			cpus: (per(per(counted($in; 2); 1000000); $time) | rounded(2)),
			peak_mib: (per(map(.[4]) | max; 1048576) | rounded(0)),
			written_mib_s: (per(per(counted($in; 5); 1048576); $time) | rounded(1)),
			cpu_wait: share(counted($in; 6); $time),
			io_wait: share(counted($in; 7); $time)
		})
	  }) | from_entries) as $units
	| def used($name; $names; $owners): {
		name: $name,
		cpus: ($names | map($units[.].cpus) | if any(.[]; . == null) then null else add | rounded(2) end),
		owned: ($owners | map($run.bound_to[.] | split(",") | length) | add)
	  };
	  used("program CPU"; $run.program_units; $run.program_units) as $program
	| used("NATS CPU"; [range($run.nodes) | "nats-\(.)"]; ["nats"]) as $nats
	| used("generator CPU"; ["generator"]; ["generator"]) as $generator
	| ([$program, $nats, $generator] + [$run.program_units[] | select(. != "all") | used("\(.) CPU"; [.]; [.])]) as $processes
	| def full: .cpus != null and .cpus > 0.9 * .owned;
	  ($lag[0] | between($from; $to) | map(select(.[1] >= 0))) as $lags
	| per(growth($lags; 1); seconds($lags)) as $lag_growth
	| ($graph.nodes // []) as $nodes
	| ([$graph.edges[]? | {
		source: $nodes[.source_index // 0].id, target: $nodes[.target_index // 0].id, calls: (.calls // 0 | tonumber)
	  }] | group_by([.source, .target]) | map({key: "\(.[0].source) -> \(.[0].target)", value: (map(.calls) | add)})
	  | from_entries) as $shown
	| ([$load.edges[]? | {key: "\(.source) -> \(.target)", value: .}] | from_entries) as $sent
	| ([$sent | to_entries[] | .key as $edge | .value | ($shown[$edge] // 0) as $calls
		| select($calls < .calls or $calls > .calls + .unknown_calls)
		| {edge: $edge, shown: $calls, least: .calls, most: (.calls + .unknown_calls)}]
	  + [$shown | to_entries[] | select($sent[.key] == null) | {edge: .key, shown: .value, least: 0, most: 0}]) as $outside
	| ([($processes[] | select(.cpus == null) | "\(.name) not measured"),
		(if ([$units[]?.io_wait // empty] | length) == 0 then "disk wait not measured" else empty end),
		(if $lag_growth == null then "queue not measured" else empty end)
	  ]) as $unmeasured
	| ([($processes[] | select(full) | .name),
		(if ([$units[].io_wait // 0] | max // 0) > 0.1 then "disk" else empty end),
		(if ($lag_growth // 0) > 1 then "processor falls behind" else empty end)
	  ]) as $limits
	| ($run.rate > 0 and $requests_per_second >= 0.95 * $run.rate) as $rate_reached
	| $stats.pairing.observed as $observed
	| ($lag[0] | last // [] | map(if . == -1 then null else . end)) as $left
	| ({
		sent: checked([$load.requests, $load.measured_requests]; $load.requests > 0 and $load.measured_requests > 0),
		accepted_whole: checked([$load.rejected_spans, $load.refused]; $load.rejected_spans == 0 and $load.refused == 0),
		unknown: checked([$load.unknown, $run.outages]; $load.unknown <= $run.outages * $run.workers),
		edges: checked([$graph, (if ($load.edges | length) > 0 then true else null end), ($load.edges[]?.unknown_calls)];
			$outside == []),
		observed: checked([$observed, $load.observed, $load.unknown_observed];
			$observed >= $load.observed and $observed <= $load.observed + $load.unknown_observed),
		final_stats: checked([$stats.final, $front.final]; $stats.final and $front.final),
		nothing_after_export: checked([$stats.graph.calls_total, $graph]; $stats.graph.calls_total == ([$shown[]] | add // 0)),
		queue_empty: checked([$left[1]]; $left[1] == 0),
		dead_letters: checked([$left[2]]; $left[2] == 0),
		stayed_up: checked([$run.stopped]; $run.stopped == ""),
		faults: checked([$run.planned, $run.injected]; $run.planned == $run.injected)
	  } + (if $run.expect == "" then {} else {
		provoked: ({
			retries: ($load.retries > 0),
			refusals: (([$load.answers | .ResourceExhausted, .["429"]] | add // 0) > 0),
			overload: (if $generator.cpus == null then null else ($rate_reached or ($generator | full)) == false end)
		}[$run.expect] as $felt | checked([$felt]; $felt))
	  } end)) as $checks
	| ($checks | to_entries | map(select(.value != "ok") | "\(.key)=\(.value)") | join(", ")) as $failed
	| $run + {
		passed: ($failed == ""), $failed, $checks, $outside,
		requests: $load.requests, unknown: $load.unknown, unsent: $load.unsent, retries: $load.retries, answers: $load.answers,
		spans_per_second: ($spans_per_second | round),
		mb_per_second: ($requests_per_second * $load.bytes_per_request / 1000000 | rounded(1)),
		p50_ms: ($load.p50_ms | rounded(1)), p99_ms: ($load.p99_ms | rounded(1)),
		program_cpus: $program.cpus, spans_per_cpu_second: (per($spans_per_second; $program.cpus) | rounded(0)),
		nats_cpus: $nats.cpus, generator_cpus: $generator.cpus,
		lag_growth_per_second: ($lag_growth | rounded(1)), evicted: $stats.pairing.evicted, $units, $rate_reached,
		limiting: ($unmeasured + $limits
			+ (if $limits == [] and ($rate_reached | not) then ["limit not identified"] else [] end))
	  }' >"$out/result.json"
jq -r '"\(.passed) \(.failed)"' "$out/result.json"
jq -e .passed "$out/result.json" >/dev/null
