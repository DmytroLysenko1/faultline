#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=hack/load-probes-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/load-probes-lib.sh" "$@"

install_tools() {
	mkdir "$1"
	cat >"$1/tool" <<'TOOL'
#!/usr/bin/env bash
set -euo pipefail
case "${0##*/} ${1:-} ${2:-}" in
"natsaccounts -out "*) printf "# %s\nNATS_CREDS_FILE='$2/creds'\n" all ingester processor provisioner tokens ;;
"faultline provision "*) [[ "$INSTANCE" == load-provisioner && -d "$CHECKPOINT_DIR" ]] ;;
"faultline tokens init") [[ "$INSTANCE" == load-tokens ]] ;;
"faultline tokens issue") echo "a token" ;;
"loadgen "*)
	[[ "$INGEST_TOKEN" == "a token" && -z "$no_result" ]] || exit 0
	cat "$fixture/load.json"
	exit "$loadgen_code"
	;;
"faultctl graph export")
	echo poll >>"$box/exports"
	polls="$(wc -l <"$box/exports")"
	((polls > 1)) || exit 1
	jq --argjson missing "$((polls <= shown_late ? 3 : 0))" '.edges[1].calls = "\(12 - $missing)"' "$fixture/graph.json"
	;;
esac
TOOL
	chmod +x "$1/tool"
	for name in natsaccounts faultline loadgen faultctl; do
		ln -s tool "$1/$name"
	done
}

# shellcheck disable=SC2032,SC2317,SC2329
stand_in_for_the_machine() {
	uname() { echo "$machine"; }
	lscpu() { printf '0,0\n1,1\n2,0\n3,1\n' | head -n "$cpus"; }
	port_free() { [[ "$1" != "$taken_port" ]]; }
	sudo() { "$@"; }
	rm() { [[ -z "$rm_fails" ]] && command rm "$@"; }
	sleep() {
		SECONDS=$((SECONDS + 10))
		[[ -z "$stopped_at" ]] || ((SECONDS < stopped_at)) || sh -c 'kill -TERM $PPID'
	}
	curl() {
		local url="${*: -1}" pending dead=0
		[[ "$url" != *":$silent_port/"* ]] || return 7
		[[ "$url" == */jsz* ]] || return 0
		[[ -z "$silent_queue" ]] || return 7
		pending="$((queue_until > SECONDS ? 5 : 0))"
		[[ -z "$dead_letter" ]] || dead=1
		printf '{"account_details":[{"stream_detail":[{"name":"SPANS_0","cluster":{"leader":"%s"},' "$leader"
		((SECONDS < cut_until)) && return 28
		printf '"state":{"messages":9},"consumer_detail":[{"num_pending":%d}]},' "$pending"
		printf '{"name":"DLQ","state":{"messages":%d}}]}]}' "$dead"
	}
	systemd-run() {
		local unit property=""
		while [[ "$1" != -- ]]; do
			[[ "$1" != --unit=* ]] || unit="${1#--unit=}"
			[[ "$1" != AllowedCPUs=* && "$1" != MemoryMax=* && "$1" != TimeoutStopSec=* ]] || property+=" ${1#*=}"
			shift
		done
		shift
		[[ ! -e "$box/units/$unit" ]] || return 1
		echo active >"$box/units/$unit"
		echo "$unit$property" >>"$box/launched"
		[[ "$unit" != load-generator.service ]] || { echo "$SECONDS" >"$box/born" && "$@"; } || echo failed >"$box/units/$unit"
	}
	state_now() {
		if [[ "$1" == "load-$dies.service" && -e "$box/units/$1" && ! -e "$box/died" ]] && ((SECONDS >= dies_at)); then
			touch "$box/died"
			echo failed >"$box/units/$1"
			[[ -z "$dies_without_an_error" ]] || command rm "$box/units/$1"
		fi
		if [[ "$1" == load-generator.service && "$(cat "$box/units/$1" 2>/dev/null)" == active ]] &&
			((SECONDS >= $(cat "$box/born") + 60)); then
			command rm "$box/units/$1"
		fi
		cat "$box/units/$1" 2>/dev/null || echo inactive
	}
	systemctl() {
		local unit="${*: -1}" now
		now="$(state_now "$unit")"
		case "$1" in
		show) [[ -z "$no_answer" || ! -e "$box/born" ]] && echo "$now" ;;
		kill) [[ "$now" == active && -z "$survives" ]] && echo failed >"$box/units/$unit" ;;
		stop)
			[[ "$now" == active ]] || return 0
			[[ -z "$survives" ]] || return 1
			jq -c '{msg: "pipeline.stats"} + ., {msg: "pipeline.stopped"}' "$fixture/stats.json" >>"$out/${unit:5:${#unit}-13}.log"
			command rm "$box/units/$unit"
			[[ "$unit" != "load-$stops_badly.service" ]] || echo failed >"$box/units/$unit"
			;;
		reset-failed) [[ "$now" == failed ]] && command rm "$box/units/$unit" ;;
		esac
	}
}

chain() {
	local name="$1" code=0
	shift
	box="$cases/${name// /-}"
	mkdir -p "$box/units"
	[[ "${1:-}" != old_output=* ]] || mkdir "$box/the output"
	install_tools "$box/a bin"
	set +e
	(
		set -e
		export fixture box shown_late=0 no_result="" loadgen_code=0
		machine=Linux cpus=4 taken_port="" silent_queue="" rm_fails="" silent_port=none queue_until=0 dead_letter="" leader=nats-1 cut_until=0
		dies=none dies_at=0 dies_without_an_error="" no_answer="" survives="" stops_badly="" stopped_at=""
		export TMPDIR="$box/a bin" LOAD_TOOLS="$box/a bin" LOAD_PROGRAM="$box/a bin" LOAD_RATE=5 LOAD_FAULTS="20:kill-all" LOAD_EXPECT=retries
		# shellcheck disable=SC2163
		(($# == 0)) || export "$@"
		SECONDS=0
		# shellcheck source=hack/load-run.sh
		source hack/load-run.sh
		stand_in_for_the_machine
		cgroup_root="$cgroup"
		main "$box/the output"
	) >"$box/stdout" 2>"$box/stderr"
	code=$?
	set -e
	got="$(cat "$box/stdout")"
	[[ -n "$got" ]] || got="$(tail -n 1 "$box/stderr" | sed -E "s/^[0-9:]+ load: //; s/^mkdir: .*: (File exists)$/\1/; s|$box|.|g")"
	((code == 0)) || got+=", exit $code"
	[[ -z "$(ls "$box/units")" ]] || got+=", left: $(cd "$box/units" && echo *)"
}

run() {
	local name="$1" wanted="$2"
	chosen "$name" || return 0
	shift 2
	chain "$name" "$@"
	said "$name" "$wanted" "$got"
}

stopped() {
	said "$1" "$2" "$(jq -r .stopped "$box/the output/run.json")"
}

run "a program killed as planned" "true "
if chosen; then
	said "the limits each process gets" "all 0,2 2G 30 (2 times), generator 3 4G 30 (1 times), nats-0 1 512M 30 (1 times)" \
		"$(sed 's/^load-//; s/\.service//' "$box/launched" | sort | uniq -c | awk '{ print $2, $3, $4, $5, "(" $1 " times)" }' | paste -sd ',' - | sed 's/,\([a-z]\)/, \1/g')"
	said "a sample of a process" "all 5000000 111 222 333 444 555" "$(cut -f 2- "$box/the output/samples.tsv" | sort -u | tr '\t' ' ')"
	said "each fault and its outage" "kill-all kill-all 1 number" "$(jq -r '"\(.planned) \(.injected) \(.outages) \(.drain_seconds | type)"' "$box/the output/run.json")"
fi
run "the only NATS node is stopped and comes back" "true " LOAD_FAULTS="20:stop-nats 40:start-nats"
run "a processor and the leading NATS node are killed" "true " LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_FAULTS="20:kill-processor 30:stop-nats 50:start-nats"
if chosen; then
	said "what was started again" "nats-1 processor" "$(sed 's/^load-//; s/\.service.*//' "$box/launched" | sort | uniq -d | paste -sd ' ' -)"
	said "the outages of two faults" "kill-processor stop-nats start-nats 2" "$(jq -r '"\(.injected) \(.outages)"' "$box/the output/run.json")"
fi
run "NATS died before its planned stop" "false stayed_up=wrong, exit 1" LOAD_FAULTS="20:stop-nats 40:start-nats" dies=nats-0 dies_at=10
if chosen; then
	stopped "the dead NATS node is named" "nats-0"
fi
run "the program died before it was killed" "false stayed_up=wrong, exit 1" dies=all dies_at=10
run "the processor died before it was killed" "false stayed_up=wrong, exit 1" LOAD_ROLES=apart LOAD_FAULTS="20:kill-processor" dies=processor dies_at=10
run "NATS died and nobody planned it" "false stayed_up=wrong, exit 1" dies=nats-0 dies_at=10
run "NATS ended without an error" "false stayed_up=wrong, exit 1" dies=nats-0 dies_at=10 dies_without_an_error=yes
run "the ingester ends badly on TERM" "false stayed_up=wrong, exit 1" LOAD_ROLES=apart LOAD_FAULTS="20:kill-processor" stops_badly=ingester
if chosen; then
	stopped "a bad end on TERM is named" "ingester on TERM"
fi
run "systemd does not answer" "systemd does not tell the state of generator, exit 1" no_answer=yes
run "a process outlives KILL" "all still runs after KILL, exit 1, left: load-all.service load-generator.service load-nats-0.service" survives=yes
run "the load ended before the last fault" "false faults=wrong, exit 1" LOAD_FAULTS="20:kill-all 500:stop-nats"
run "an unknown fault" "unknown fault kill-everything, exit 1" LOAD_FAULTS="20:kill-everything"
run "nobody leads the stream" "the leading NATS node is unknown, nothing is stopped, exit 1" LOAD_NATS_NODES=3 LOAD_FAULTS="20:stop-nats" leader=
run "the generator gave no result" "the generator failed or gave no result, see ./the output/generator.log, exit 1" no_result=yes
run "the generator failed after its result" "the generator failed or gave no result, see ./the output/generator.log, exit 1" loadgen_code=1
run "the graph still grows after the load" "true " LOAD_DRAIN_LIMIT=300 shown_late=8
run "the queue empties late" "true " LOAD_DRAIN_LIMIT=300 queue_until=130
run "the queue never empties" "false queue_empty=wrong, exit 1" queue_until=100000
if chosen; then
	said "the wait for the queue has an end" "yes" "$(sed -n 's/.*confirmed 30, after \([0-9]*\) s/\1/p' "$box/stderr" | awk '{ print ($1 >= 90 && $1 < 200 ? "yes" : $1) }')"
fi
run "the queue was never read" "false queue_empty=no data, dead_letters=no data, exit 1" silent_queue=yes
run "the monitor cuts its answers for a while" "true " cut_until=50
run "a dead letter in the journal" "false dead_letters=wrong, exit 1" dead_letter=yes
run "NATS is not ready" "nats-0 is not ready, exit 1" silent_port=8222
run "the ingester is not ready" "ingester is not ready, exit 1" LOAD_ROLES=apart silent_port=8081
for port in 4317 4318 8080 8081 4222 8222 6222; do
	run "port $port is in use" "port $port is taken, exit 1" taken_port="$port"
done
run "the port of the third node is in use" "port 4224 is taken, exit 1" LOAD_NATS_NODES=3 taken_port=4224
run "another machine" "the load runs only on Linux with systemd, exit 1" machine=Darwin
run "too few CPUs for the load" "load-cpus: 4 CPUs are needed, the machine shows 2, exit 1" cpus=2
run "an unknown layout" "LOAD_ROLES must be all or apart, not al, exit 1" LOAD_ROLES=al
run "an output folder that exists" "File exists, exit 1" old_output=yes
run "the clean-up fails after a right run" "true " rm_fails=yes
run "a run stopped from outside" "fault: kill-all, exit 143" stopped_at=40
finish
