#!/usr/bin/env bash
set -euo pipefail

if (($# != 1)); then
	echo "usage: $0 <output directory of load-run.sh>" >&2
	exit 2
fi
out="$1"
rm -f "$out/result.json"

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
	def together($units): map($units[.].cpus) | if any(.[]; . == null) then null else add end;
	def share($wait; $time): per(per($wait; 1000000); $time) | rounded(2);

	$run[0] as $run | $load[0] as $load | $graph[0] as $graph
	| ($processor[0] // {}) as $stats | ($ingester[0] // {}) as $front
	| $load.measured_from_ms as $from | $load.measured_to_ms as $to
	| (($to - $from) / 1000) as $window
	| ($load.measured_requests * $load.spans_per_request / $window) as $rate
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
	| ($lag[0] | between($from; $to) | map(select(.[1] >= 0))) as $lags
	| (if $run.roles == "all" then ["all"] else ["ingester", "processor"] end | together($units)) as $program_cpus
	| ([range($run.nodes) | "nats-\(.)"] | together($units)) as $nats_cpus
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
	| ([
		(if $program_cpus == null then "program CPU not measured" else empty end),
		(if $nats_cpus == null then "NATS CPU not measured" else empty end),
		(if $units.generator.cpus? == null then "generator CPU not measured" else empty end),
		(if ([$units[]?.io_wait // empty] | length) == 0 then "disk wait not measured" else empty end),
		(if ($lags | length) < 2 then "queue not measured" else empty end)
	  ]) as $unmeasured
	| ([
		(if ($units.generator.cpus // 0) > 0.9 then "generator" else empty end),
		(if ($program_cpus // 0) > 1.8 then "program CPU" else empty end),
		(if ($units.ingester.cpus // 0) > 0.9 then "ingester CPU" else empty end),
		(if ($units.processor.cpus // 0) > 0.9 then "processor CPU" else empty end),
		(if ($nats_cpus // 0) > 0.9 then "NATS CPU" else empty end),
		(if ([$units[].io_wait // 0] | max // 0) > 0.1 then "disk" else empty end),
		(if (per(growth($lags; 1); seconds($lags)) // 0) > 1 then "processor falls behind" else empty end)
	  ]) as $limits
	| ($run.rate > 0 and $load.measured_requests / $window >= 0.95 * $run.rate) as $rate_reached
	| ($stats.pairing // {}) as $pairs
	| ($lag[0] | last // [] | .[1]) as $left
	| ({
		sent: checked([$load.requests, $load.spans]; $load.requests > 0 and $load.spans > 0),
		accepted_whole: checked([$load.rejected_spans, $load.refused]; $load.rejected_spans == 0 and $load.refused == 0),
		edges: checked([$graph, $load.unknown, (if ($load.edges | length) > 0 then true else null end), ($load.edges[]?.unknown_calls)];
			$outside == []),
		observed: checked([$pairs.observed, $load.observed, $load.unknown_observed];
			$pairs.observed >= $load.observed and $pairs.observed <= $load.observed + $load.unknown_observed),
		pairing: checked([$pairs | .observed, .matched, .duplicate, .unpairable, .evicted, .expired, .pending];
			$pairs.observed == 2 * $pairs.matched + $pairs.duplicate + $pairs.unpairable + $pairs.evicted
			+ $pairs.expired + $pairs.pending),
		final_stats: checked([$stats.final]; $stats.final == true),
		nothing_after_export: checked([$stats.graph.calls_total, $graph]; $stats.graph.calls_total == ([$shown[]] | add // 0)),
		queue_empty: checked([$left | select(. != -1)]; $left == 0),
		dead_letters: checked([$stats.feed.dead_lettered]; $stats.feed.dead_lettered == 0),
		stayed_up: checked([$run.stopped]; $run.stopped == ""),
		faults: checked([$run.faults, $run.injected];
			($run.faults | split(" ") | map(select(. != "") | sub("^[0-9]+:"; "")) | join(" ")) == $run.injected)
	  } + (if ($run.expect // "") == "" then {} else {
		provoked: checked([$load[$run.expect] // ($load.answers | select($run.expect == "refusals"))];
			if $run.expect == "refusals" then ([$load.answers | .ResourceExhausted, .["429"]] | add // 0) > 0
			else $load[$run.expect] > 0 end)
	  } end)) as $checks
	| $run + {
		passed: ($checks | all(. == "ok")), checks: $checks, outside: $outside,
		requests: $load.requests, unknown: $load.unknown, retries: $load.retries, answers: $load.answers, late: $load.late,
		spans_per_second: ($rate | round),
		mb_per_second: ($rate / $load.spans_per_request * $load.bytes_per_request / 1000000 | rounded(1)),
		p50_ms: ($load.p50_ms | rounded(1)), p99_ms: ($load.p99_ms | rounded(1)),
		program_cpus: ($program_cpus | rounded(2)), spans_per_cpu_second: (per($rate; $program_cpus) | rounded(0)),
		nats_cpus: ($nats_cpus | rounded(2)), generator_cpus: $units.generator.cpus,
		lag_growth_per_second: (per(growth($lags; 1); seconds($lags)) | rounded(1)), lag_max: ($lags | map(.[1]) | max),
		evicted: $pairs.evicted, units: $units,
		rate_reached: $rate_reached,
		limiting: ($unmeasured + $limits
			+ (if $limits == [] and ($rate_reached | not) then ["limit not identified"] else [] end)),
		processor_stats: {
			pairing: $pairs, pipeline: $stats.pipeline, checkpoint: $stats.checkpoint, feed: $stats.feed
		},
		admission: $front.admission, ingest: $front.ingest
	  }' >"$out/result.json.new"
mv "$out/result.json.new" "$out/result.json"
jq -r '"\(.passed) \(.checks | to_entries | map(select(.value != "ok") | "\(.key)=\(.value)") | join(", "))"' "$out/result.json"
jq -e .passed "$out/result.json" >/dev/null
