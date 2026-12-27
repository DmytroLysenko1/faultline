#!/usr/bin/env bash

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root" || exit
unset GOMAXPROCS CGO_ENABLED INSTANCE "${!LOAD_@}"
cases="$(cd "$(mktemp -d "${TMPDIR:-/tmp}/load-probes.XXXXXX")" && pwd)"
trap 'rm -rf "$cases"' EXIT
broken=0
asked="${1:-}"
matched=0
in_case=0

chosen() {
	if (($# > 0)); then
		in_case=0
		[[ "$asked" != --list ]] || echo "$1"
		[[ -n "$asked" && "$asked" != "$1" ]] || in_case=1 matched=1
	fi
	((in_case == 1))
}

finish() {
	if [[ "$asked" != --list ]] && ((matched == 0)); then
		echo "no case is named '$asked'" >&2
		exit 2
	fi
	exit "$broken"
}

# shellcheck disable=SC2034
four_cpus='0,0\n1,1\n2,0\n3,1\n'
plain() {
	# shellcheck disable=SC2154
	sed -E "s|[^ =]*/load-trees\.[^/ ]*|TREES|g; s|^in ${repo_root##*/}:|in REPO:|; s|$repo_root|REPO|g; s|$box|.|g
		s|load\.[A-Za-z0-9]{6}|WORK|g; s|--uid=$(id -u) --gid=$(id -g)|--uid=ME --gid=MINE|" "$@"
}

fixture="$cases/right-run"
report="$cases/report.json"
cgroup="$cases/cgroup"
mkdir -p "$fixture" "$cgroup/load-all.service"
cat >"$fixture/load.json" <<'FILE'
{"started_at_ms":900,"measured_from_ms":1000,"measured_to_ms":3000,"spans_per_request":10,"bytes_per_request":1000000,
"requests":10,"unknown":0,"refused":0,"retries":3,"rejected_spans":0,"observed":80,"matched":30,
"measured_requests":10,"unsent":3,"caught_up":true,"p50_ms":1.26,"p99_ms":2.34,"answers":{"Unavailable":3},
"edges":[{"source":"a","target":"b","calls":20},{"source":"c","target":"d","calls":10}]}
FILE
cat >"$fixture/run.json" <<'FILE'
{"roles":"all","program_units":["all"],"nodes":1,"protocol":"grpc","gzip":true,"rate":5,"workers":4,
"planned":"kill-all","injected":"kill-all","drain_seconds":1,"stopped":"","expect":"retries",
"bound_to":{"all":"0,2","ingester":"0","processor":"2","nats":"1","generator":"3","shared":"NATS and generator share core 1"}}
FILE
cat >"$fixture/graph.json" <<'FILE'
{"nodes":[{"id":"a"},{"id":"b"},{"id":"c"},{"id":"d"}],
"edges":[{"target_index":1,"calls":"20"},{"source_index":2,"target_index":3,"calls":"10"}]}
FILE
cat >"$fixture/stats.json" <<'FILE'
{"final":true,"pairing":{"observed":80,"evicted":6},"graph":{"calls_total":30}}
FILE
cat >"$fixture/samples.tsv" <<'FILE'
500	all	0	1	943718400	0	0	0
1000	all	5000000	1	314572800	8388608	0	0
2000	all	6000000	1	419430400	10485760	300000	100000
2500	all	400000	1	94371840	1048576	0	0
3000	all	1000000	1	104857600	2097152	100000	20000
3500	all	9000000	1	943718400	94371840	9000000	9000000
1000	nats-0	0	1	52428800	0	0	0
3000	nats-0	200000	1	62914560	3145728	0	40000
1000	generator	0	1	73400320	0	0	0
3000	generator	400000	1	83886080	0	1000000	0
FILE
cat >"$fixture/lag.tsv" <<'FILE'
500	900	0
1000	4	0
2000	9	0
3000	5	0
4000	0	0
FILE
cat >"$report" <<'FILE'
{"answers":{"Unavailable":3},
"bound_to":{"all":"0,2","generator":"3","ingester":"0","nats":"1","processor":"2","shared":"NATS and generator share core 1"},
"checks":{"accepted_whole":"ok","caught_up":"ok","dead_letters":"ok","edges":"ok","faults":"ok","final_stats":"ok","nothing_after_export":"ok","observed":"ok","provoked":"ok","queue_empty":"ok","sent":"ok","stayed_up":"ok","unknown":"ok"},
"drain_seconds":1,"evicted":6,"expect":"retries","failed":"","generator_cpus":0.2,"gzip":true,"injected":"kill-all",
"lag_growth_per_second":0.5,"limiting":[],"mb_per_second":5,"nats_cpus":0.1,"nodes":1,"outside":[],"p50_ms":1.3,
"p99_ms":2.3,"passed":true,"planned":"kill-all","program_cpus":1,"program_units":["all"],"protocol":"grpc","rate":5,
"rate_reached":true,"requests":10,"retries":3,"roles":"all","spans_per_cpu_second":50,"spans_per_second":50,"stopped":"",
"units":{"all":{"cpu_wait":0.2,"cpus":1,"io_wait":0.06,"peak_mib":900,"written_mib_s":2},"generator":{"cpu_wait":0.5,"cpus":0.2,"io_wait":0,"peak_mib":80,"written_mib_s":0},"nats-0":{"cpu_wait":0,"cpus":0.1,"io_wait":0.02,"peak_mib":60,"written_mib_s":1.5}},
"unknown":0,"unsent":3,"workers":4}
FILE
cat >"$cgroup/load-all.service/cpu.stat" <<'FILE'
usage_usec 5000000
user_usec 4000000
FILE
cat >"$cgroup/load-all.service/memory.current" <<'FILE'
111
FILE
cat >"$cgroup/load-all.service/memory.peak" <<'FILE'
222
FILE
cat >"$cgroup/load-all.service/io.stat" <<'FILE'
8:0 rbytes=1 wbytes=300 rios=1
8:16 rbytes=1 wbytes=33 rios=1
FILE
cat >"$cgroup/load-all.service/cpu.pressure" <<'FILE'
some avg10=0.00 avg60=0.00 avg300=0.00 total=444
full avg10=0.00 avg60=0.00 avg300=0.00 total=9
FILE
cat >"$cgroup/load-all.service/io.pressure" <<'FILE'
some avg10=0.00 avg60=0.00 avg300=0.00 total=555
full avg10=0.00 avg60=0.00 avg300=0.00 total=9
FILE

said() {
	local name="$1" wanted="${2//$'\n'/ }" got="${3//$'\n'/ }" state=ok
	if [[ "$got" != "$wanted" ]]; then
		state="BROKEN, wanted $wanted"
		# shellcheck disable=SC2034
		broken=1
	fi
	printf '%s | %s | %s\n' "$name" "$got" "$state"
}
