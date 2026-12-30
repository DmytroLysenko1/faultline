#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=hack/load-probes-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/load-probes-lib.sh" "$@"

install_tools() {
	mkdir "$1"
	cat >"$1/tool" <<'TOOL'
#!/usr/bin/env bash
set -euo pipefail
echo "${0##*/} $* | INSTANCE=${INSTANCE-}" >>"$box/calls"
case "${0##*/} ${1:-} ${2:-}" in
"natsaccounts -out "*) printf "# %s\nNATS_CREDS_FILE='$2/creds'\n" all ingester processor provisioner tokens ;;
"faultline provision "*) [[ "$INSTANCE" == load-provisioner && -d "$CHECKPOINT_DIR" ]] ;;
"faultline tokens init") [[ "$INSTANCE" == load-tokens ]] ;;
"faultline tokens issue")
	if grep -qsE '^load-(all|ingester)' "$box/launched"; then
		echo "the token is issued after the start of the program" >&2
		exit 1
	fi
	echo "a token"
	;;
"loadgen "*)
	[[ "$INGEST_TOKEN" == "a token" && -z "$no_result" ]] || exit 0
	cat "$fixture/load.json"
	exit "$loadgen_code"
	;;
"faultctl graph export")
	echo poll >>"$box/exports"
	polls="$(wc -l <"$box/exports")"
	((polls > 1)) || exit 1
	jq --argjson missing "$((polls <= shown_late ? 3 : 0))" '.edges[1].calls = "\(10 - $missing)"' "$fixture/graph.json"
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
	lscpu() { printf '%b' "$four_cpus" | head -n "$cpus"; }
	port_free() { [[ "$1" != "$taken_port" ]]; }
	sudo() { "$@"; }
	rm() { [[ -z "$rm_fails" ]] && command rm "$@"; }
	sleep() {
		SECONDS=$((SECONDS + 10))
		[[ -z "$stopped_at" ]] || ((SECONDS < stopped_at)) || sh -c 'kill -TERM $PPID'
	}
	curl() {
		local url="${*: -1}" pending dead=0
		echo "$url" >>"$box/urls"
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
		echo "$*" >>"$box/given"
		while [[ "$1" != -- ]]; do
			[[ "$1" != --unit=* ]] || unit="${1#--unit=}"
			[[ "$1" != AllowedCPUs=* && "$1" != MemoryMax=* && "$1" != TimeoutStopSec=* ]] || property+=" ${1#*=}"
			shift
		done
		shift
		[[ ! -e "$box/units/$unit" ]] || return 1
		echo active >"$box/units/$unit"
		echo "$unit$property" >>"$box/launched"
		[[ "$unit" != load-generator.service ]] || cp "$work"/*.env "$work"/nats-*.conf "$box"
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
			jq -c "{msg: \"pipeline.stats\"} + ($stats_at_stop), {msg: \"pipeline.stopped\"}" "$fixture/stats.json" >>"$out/${unit:5:${#unit}-13}.log"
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
		dies=none dies_at=0 dies_without_an_error="" no_answer="" survives="" stops_badly="" stopped_at="" stats_at_stop=.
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

unit() {
	local name="$1" cpus="$2" memory="$3" env_file="$4"
	shift 4
	echo "--quiet --expand-environment=no --unit=load-$name.service --uid=ME --gid=MINE" \
		"-p AllowedCPUs=$cpus -p MemoryMax=$memory -p MemorySwapMax=0" \
		"-p CPUAccounting=yes -p MemoryAccounting=yes -p IOAccounting=yes" \
		"-p TimeoutStopSec=30 -p LimitNOFILE=65536 -p WorkingDirectory=REPO" \
		"-p StandardOutput=append:./the output/$name.log -p StandardError=append:./the output/$name.log" \
		"-- bash -c set -a; source \"\$1\"; set +a; shift; exec \"\$@\" $name ./a bin/WORK/$env_file.env $*"
}

asked_units() {
	local node
	for node in 0 1 2; do
		unit "nats-$node" 1 512M nats "./a bin/nats-server --config ./a bin/WORK/nats-$node.conf"
	done
	unit ingester 0 2G ingester "./a bin/faultline ingester"
	unit processor 2 2G processor "./a bin/faultline processor"
	unit generator 3 4G generator "bash -c exec \"\$@\" >\"\$LOAD_RESULT\" generator ./a bin/$asked_load"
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
	said "the planned fault and the one that was made" "kill-all kill-all number" "$(jq -r '"\(.planned) \(.injected) \(.drain_seconds | type)"' "$box/the output/run.json")"
fi
three_nodes="nats://127.0.0.1:4222,nats://127.0.0.1:4223,nats://127.0.0.1:4224"
both_roles="CHECKPOINT_DIR='./a bin/WORK/spool'
NATS_CREDS_FILE='./a bin/WORK/accounts/creds'
STREAM_REPLICAS=3
GOMEMLIMIT=1632MiB"
asked_load="loadgen -protocol http -gzip=false -address 127.0.0.1:4318 -workers 7 -rate 9 -warmup 6s -duration 26s -graphs 36"
run "every setting reaches its process" "true " LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_PROTOCOL=http LOAD_GZIP=false LOAD_WORKERS=7 \
	LOAD_RATE=9 LOAD_WARMUP=6 LOAD_DURATION=26 LOAD_GRAPHS=36 LOAD_FAULTS="" LOAD_EXPECT=""
if chosen; then
	said "the unit of each process" "$(asked_units)" "$(plain "$box/given")"
	said "the env file of the generator" "INGEST_TOKEN=a\\ token
LOAD_RESULT=./the\\ output/load.json" "$(plain "$box/generator.env")"
	said "the env file of the ingester" "NATS_URL=$three_nodes
INSTANCE=load-ingester
$both_roles
API_ADDR=127.0.0.1:8081" "$(plain "$box/ingester.env")"
	said "the env file of the processor" "NATS_URL=$three_nodes
INSTANCE=load-processor
$both_roles" "$(plain "$box/processor.env")"
	said "the env file of NATS" "GOMEMLIMIT=400MiB" "$(plain "$box/nats.env")"
	said "the config of the second NATS node" "listen: 127.0.0.1:4223
max_payload: 8MB
jetstream {
  store_dir: \"./a bin/WORK/store-1\"
  sync_interval: always
  max_memory_store: 64MB
  max_file_store: 6GB
}

include accounts/nats-accounts.conf
server_name: nats-1
http: 127.0.0.1:8223
cluster {
  name: load
  listen: 127.0.0.1:6223
  routes: [nats://127.0.0.1:6222,nats://127.0.0.1:6223,nats://127.0.0.1:6224]
}" "$(plain "$box/nats-1.conf")"
	said "the calls of the tools" "faultctl graph export -o json --timeout 1m --server http://127.0.0.1:8080 | INSTANCE=
faultline provision | INSTANCE=load-provisioner
faultline tokens init | INSTANCE=load-tokens
faultline tokens issue --tenant default --stdout | INSTANCE=load-tokens
$asked_load | INSTANCE=
natsaccounts -out ./a bin/WORK/accounts | INSTANCE=" "$(plain "$box/calls" | sort -u)"
	said "the addresses that are asked" "http://127.0.0.1:8080/readyz
http://127.0.0.1:8081/readyz
http://127.0.0.1:8222/healthz?js-enabled-only=true
http://127.0.0.1:8222/jsz?accounts=true&streams=true&consumers=true
http://127.0.0.1:8223/healthz?js-enabled-only=true
http://127.0.0.1:8223/jsz?accounts=true&streams=true&consumers=true
http://127.0.0.1:8224/healthz?js-enabled-only=true
http://127.0.0.1:8224/jsz?accounts=true&streams=true&consumers=true" "$(sort -u "$box/urls")"
	said "the settings in the description of the run" '{"roles":"apart","program_units":["ingester","processor"],"nodes":3,"protocol":"http","gzip":false,"rate":9,"workers":7,"planned":"","injected":"","stopped":"","expect":"","bound_to":{"all":"0,2","ingester":"0","processor":"2","nats":"1","generator":"3","shared":"ingester and processor share core 0; NATS and generator share core 1"}}' "$(jq -c 'del(.drain_seconds)' "$box/the output/run.json")"
fi
run "no setting at all" "true " LOAD_RATE= LOAD_FAULTS= LOAD_EXPECT=
if chosen; then
	said "the default command of the generator" \
		"loadgen -protocol grpc -gzip=true -address 127.0.0.1:4317 -workers 4 -rate 0 -warmup 5s -duration 25s -graphs 35 | INSTANCE=" \
		"$(grep '^loadgen' "$box/calls")"
fi
run "the only NATS node is stopped and comes back" "true " LOAD_FAULTS="20:stop-nats 40:start-nats"
run "a processor and the leading NATS node are killed" "true " LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_FAULTS="20:kill-processor 30:stop-nats 50:start-nats"
if chosen; then
	said "what was started again" "nats-1 processor" "$(sed 's/^load-//; s/\.service.*//' "$box/launched" | sort | uniq -d | paste -sd ' ' -)"
	said "every fault is written" "kill-processor stop-nats start-nats" "$(jq -r .injected "$box/the output/run.json")"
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
run "the final statistics are cut" "false final_stats=wrong, exit 1" stats_at_stop='(.final = false), (.incomplete = true)'
if chosen; then
	said "the cut statistics are explained" "the stop budget of all cut its final statistics, the line is not used and final_stats will not pass" \
		"$(sed -n 's/^[0-9:]* load: \(the stop budget .*\)/\1/p' "$box/stderr")"
fi
run "only cut statistics" "false observed=no data, final_stats=no data, nothing_after_export=no data, exit 1" stats_at_stop='.incomplete = true'
run "a process outlives KILL" "all still runs after KILL, exit 1, left: load-all.service load-generator.service load-nats-0.service" survives=yes
run "the load ended before the last fault" "false faults=wrong, exit 1" LOAD_FAULTS="20:kill-all 500:stop-nats"
run "an unknown fault" "unknown fault kill-everything, exit 1" LOAD_FAULTS="20:kill-everything"
run "nothing to start again" "no NATS node is stopped, nothing to start, exit 1" LOAD_FAULTS="20:start-nats"
run "a node is started again twice" "no NATS node is stopped, nothing to start, exit 1" LOAD_FAULTS="20:stop-nats 30:start-nats 40:start-nats"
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
