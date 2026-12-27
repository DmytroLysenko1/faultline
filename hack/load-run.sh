#!/usr/bin/env bash
set -euo pipefail

if (($# != 1)); then
	echo "usage: $0 <new output directory>, settings come from the environment" >&2
	exit 2
fi
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$1"
out="$(cd "$1" && pwd)"
cd "$repo_root"
# shellcheck source=hack/lib.sh
source hack/lib.sh
# shellcheck disable=SC2034
script=load

tools="${LOAD_TOOLS:?directory with nats-server, loadgen and faultctl}"
program="${LOAD_PROGRAM:?directory with faultline and natsaccounts}"
roles="${LOAD_ROLES:-all}"
nodes="${LOAD_NATS_NODES:-1}"
protocol="${LOAD_PROTOCOL:-grpc}"
gzip="${LOAD_GZIP:-true}"
workers="${LOAD_WORKERS:-4}"
rate="${LOAD_RATE:-0}"
warmup="${LOAD_WARMUP:-5}"
duration="${LOAD_DURATION:-25}"
graphs="${LOAD_GRAPHS:-35}"
faults="${LOAD_FAULTS:-}"
drain_limit="${LOAD_DRAIN_LIMIT:-90}"
expect="${LOAD_EXPECT:-}"
settled_polls=3

nats_port=4222
monitor_port=8222
route_port=6222
grpc_port=4317
http_port=4318
api_port=8080
ingester_api_port=8081
program_memory=2G
nats_memory=512M
ready_polls=600
poll_seconds=0.2
stop_seconds=40
cgroup_root="${LOAD_CGROUP_ROOT:-/sys/fs/cgroup/system.slice}"
isolated="${LOAD_ISOLATED:-$([[ "$(uname -s)" == Linux ]] && echo yes || echo no)}"

work="$(mktemp -d "${LOAD_WORK_ROOT:-${TMPDIR:-/tmp}}/load.XXXXXX")"
accounts="$work/accounts"
samples="$out/samples.tsv"
lag="$out/lag.tsv"
layout="none	none	none	none	none	the processes are not bound to CPUs"
[[ "$isolated" == no ]] || layout="$(lscpu -p=CPU,CORE | hack/load-cpus.sh)"
IFS=$'\t' read -r program_cpus ingester_cpus processor_cpus nats_cpus generator_cpus shared_cores <<<"$layout"
started=()
fault_nodes=()
stopped_early=()

unit() {
	echo "load-$1.service"
}

start_unit() {
	local name="$1" cpus="$2" memory="$3" env_file="$4"
	shift 4
	# shellcheck disable=SC2016
	local launch=(bash -c 'set -a; source "$1"; set +a; shift; exec "$@"' "$name" "$env_file" "$@")
	touch "$out/$name.log"
	[[ " ${started[*]-} " == *" $name "* ]] || started+=("$name")
	if [[ "$isolated" == no ]]; then
		"${launch[@]}" >>"$out/$name.log" 2>&1 &
		echo $! >"$work/$name.pid"
		return
	fi
	sudo systemd-run --quiet --collect --expand-environment=no --unit="$(unit "$name")" \
		--uid="$(id -u)" --gid="$(id -g)" \
		-p AllowedCPUs="$cpus" -p MemoryMax="$memory" -p MemorySwapMax=0 \
		-p CPUAccounting=yes -p MemoryAccounting=yes -p IOAccounting=yes \
		-p TimeoutStopSec="$stop_seconds" -p LimitNOFILE=65536 -p WorkingDirectory="$repo_root" \
		-p StandardOutput="append:$out/$name.log" -p StandardError="append:$out/$name.log" \
		-- "${launch[@]}"
}

running() {
	local name="$1"
	if [[ "$isolated" == no ]]; then
		[[ -f "$work/$name.pid" ]] && kill -0 "$(cat "$work/$name.pid")" 2>/dev/null
		return
	fi
	[[ "$(systemctl show --property=LoadState --value "$(unit "$name")")" != not-found ]]
}

signal_unit() {
	local name="$1" signal="$2"
	if [[ "$isolated" == no ]]; then
		kill "-$signal" "$(cat "$work/$name.pid")" 2>/dev/null || true
		return
	fi
	sudo systemctl kill --signal="$signal" "$(unit "$name")" 2>/dev/null || true
}

stop_unit() {
	local name="$1" signal="${2:-TERM}" polls
	signal_unit "$name" "$signal"
	for ((polls = stop_seconds * 5; polls > 0; polls--)); do
		running "$name" || return 0
		sleep "$poll_seconds"
	done
	log "$name did not stop in $stop_seconds s after $signal"
	signal_unit "$name" KILL
	return 1
}

clean_up() {
	local name
	for name in ${started[@]+"${started[@]}"}; do
		if running "$name"; then
			signal_unit "$name" KILL
		fi
	done
	rm -rf "$work"
}
trap clean_up EXIT

wait_until() {
	local what="$1" polls
	shift
	for ((polls = ready_polls; polls > 0; polls--)); do
		if "$@"; then
			return
		fi
		sleep "$poll_seconds"
	done
	tail -n 20 "$out"/*.log >&2
	fail "$what is not ready"
}

answers() {
	curl -fsS --max-time 2 "$1" >/dev/null 2>&1
}

nats_urls() {
	local node urls=()
	for ((node = 0; node < nodes; node++)); do
		urls+=("$1://127.0.0.1:$(($2 + node))")
	done
	(IFS=, && echo "${urls[*]}")
}

write_nats_conf() {
	local node="$1"
	cat >"$work/nats-$node.conf" <<CONF
server_name: nats-$node
listen: 127.0.0.1:$((nats_port + node))
http: 127.0.0.1:$((monitor_port + node))
max_payload: 8MB
jetstream {
  store_dir: "$work/store-$node"
  max_memory_store: 64MB
  max_file_store: 5GB
}
CONF
	if ((nodes > 1)); then
		cat >>"$work/nats-$node.conf" <<CONF
cluster {
  name: load
  listen: 127.0.0.1:$((route_port + node))
  routes: [$(nats_urls nats "$route_port")]
}
CONF
	fi
	echo "include accounts/nats-accounts.conf" >>"$work/nats-$node.conf"
}

start_nats_node() {
	start_unit "nats-$1" "$nats_cpus" "$nats_memory" "$work/nats.env" "$tools/nats-server" --config "$work/nats-$1.conf"
}

start_nats() {
	local node
	echo "GOMEMLIMIT=400MiB" >"$work/nats.env"
	for ((node = 0; node < nodes; node++)); do
		write_nats_conf "$node"
		start_nats_node "$node"
	done
	for ((node = 0; node < nodes; node++)); do
		wait_until "nats-$node" answers "http://127.0.0.1:$((monitor_port + node))/healthz?js-enabled-only=true"
	done
}

write_role_envs() {
	"$program/natsaccounts" -out "$accounts" >"$work/accounts.env"
	awk -v dir="$work" -v url="$(nats_urls nats "$nats_port")" -v replicas="$nodes" '
		/^# / {
			file = dir "/" $2 ".env"
			printf "NATS_URL=%s\nINSTANCE=load-%s\nCHECKPOINT_DIR=%s/spool\nSTREAM_REPLICAS=%d\n", url, $2, dir, replicas >file
			next
		}
		{ print >file }
	' "$work/accounts.env"
	mkdir -p "$work/spool"
	echo "API_ADDR=127.0.0.1:$ingester_api_port" >>"$work/ingester.env"
}

as_role() {
	local role="$1"
	shift
	(
		set -a
		# shellcheck source=/dev/null
		source "$work/$role.env"
		set +a
		"$program/faultline" "$@"
	)
}

provisioned() {
	as_role provisioner provision >>"$out/provision.log" 2>&1 && as_role tokens tokens init >>"$out/provision.log" 2>&1
}

start_program() {
	if [[ "$roles" == all ]]; then
		start_unit all "$program_cpus" "$program_memory" "$work/all.env" "$program/faultline" all
	else
		start_unit processor "$processor_cpus" "$program_memory" "$work/processor.env" "$program/faultline" processor
		start_unit ingester "$ingester_cpus" "$program_memory" "$work/ingester.env" "$program/faultline" ingester
		wait_until ingester answers "http://127.0.0.1:$ingester_api_port/readyz"
	fi
	wait_until "the graph API" answers "http://127.0.0.1:$api_port/readyz"
}

start_generator() {
	local port="$grpc_port"
	[[ "$protocol" == grpc ]] || port="$http_port"
	printf 'INGEST_TOKEN=%s\nLOAD_RESULT=%s\n' "$token" "$out/load.json" >"$work/generator.env"
	# shellcheck disable=SC2016
	start_unit generator "$generator_cpus" 4G "$work/generator.env" bash -c 'exec "$@" >"$LOAD_RESULT"' generator \
		"$tools/loadgen" -protocol "$protocol" -gzip="$gzip" -address "127.0.0.1:$port" -workers "$workers" \
		-rate "$rate" -warmup "${warmup}s" -duration "${duration}s" -graphs "$graphs"
}

milliseconds() {
	jq -n 'now * 1000 | floor'
}

sample_unit() {
	local name="$1" at="$2" group file files=()
	group="$cgroup_root/$(unit "$name")"
	for file in cpu.stat memory.current memory.peak io.stat cpu.pressure io.pressure; do
		[[ ! -r "$group/$file" ]] || files+=("$group/$file")
	done
	((${#files[@]} > 0)) || return 0
	awk -v at="$at" -v name="$name" '
		FILENAME ~ /cpu.stat$/ && $1 == "usage_usec" { cpu = $2 }
		FILENAME ~ /memory.current$/ { memory = $1 }
		FILENAME ~ /memory.peak$/ { peak = $1 }
		FILENAME ~ /io.stat$/ { written += 0; for (i = 2; i <= NF; i++) if (sub(/^wbytes=/, "", $i)) written += $i }
		FILENAME ~ /cpu.pressure$/ && $1 == "some" { sub(/^total=/, "", $5); cpu_wait = $5 }
		FILENAME ~ /io.pressure$/ && $1 == "some" { sub(/^total=/, "", $5); io_wait = $5 }
		function shown(value) { return value == "" ? "" : sprintf("%.0f", value) }
		END {
			printf "%s\t%s\t%s\t%s", at, name, shown(cpu), shown(memory)
			printf "\t%s\t%s\t%s\t%s\n", shown(peak), shown(written), shown(cpu_wait), shown(io_wait)
		}
	' "${files[@]}" >>"$samples" 2>/dev/null || true
}

streams() {
	local node
	for ((node = 0; node < nodes; node++)); do
		curl -fsS --max-time 1 "http://127.0.0.1:$((monitor_port + node))/jsz?accounts=true&streams=true&consumers=true" 2>/dev/null || true
	done | jq -c '.account_details[]?.stream_detail[]? | select(.name | startswith("SPANS_"))'
}

sample() {
	local at name
	at="$(milliseconds)"
	for name in "${started[@]}"; do
		sample_unit "$name" "$at"
	done
	streams | jq -rs --arg at "$at" '
		[$at, ([.[].consumer_detail[]?.num_pending] | max // -1), ([.[].state.bytes] | max // -1)] | @tsv' >>"$lag"
}

stream_leader() {
	streams | jq -rs 'map(.cluster.leader // empty) | first // empty'
}

note_early_stop() {
	running "$1" || stopped_early+=("$1")
}

inject() {
	local fault="$1" node
	log "fault: $fault"
	echo "$(milliseconds) $fault" >>"$out/faults.txt"
	case "$fault" in
	kill-processor)
		note_early_stop processor
		stop_unit processor KILL
		start_unit processor "$processor_cpus" "$program_memory" "$work/processor.env" "$program/faultline" processor
		;;
	kill-all)
		note_early_stop all
		stop_unit all KILL
		start_unit all "$program_cpus" "$program_memory" "$work/all.env" "$program/faultline" all
		;;
	stop-nats)
		node=nats-0
		if ((nodes > 1)); then
			node="$(stream_leader)"
			[[ -n "$node" ]] || fail "the leading NATS node is unknown, nothing is stopped"
		fi
		fault_nodes+=("${node#nats-}")
		stop_unit "$node" KILL
		;;
	start-nats)
		for node in ${fault_nodes[@]+"${fault_nodes[@]}"}; do
			start_nats_node "$node"
		done
		fault_nodes=()
		;;
	*) fail "unknown fault $fault" ;;
	esac
}

watch_load() {
	local began=$SECONDS pending=() next
	read -r -a pending <<<"$faults"
	while running generator; do
		sample
		next="${pending[0]-}"
		if [[ -n "$next" ]] && ((SECONDS - began >= ${next%%:*})); then
			inject "${next#*:}"
			unset "pending[0]"
			pending=(${pending[@]+"${pending[@]}"})
		fi
		sleep 1
	done
	((${#pending[@]} == 0)) || fail "the load ended before the faults ${pending[*]}"
	[[ -s "$out/load.json" ]] || fail "the generator gave no result, see $out/generator.log"
}

export_graph() {
	"$tools/faultctl" graph export -o json --timeout 1m --server "http://127.0.0.1:$api_port" >"$work/graph.json" 2>>"$out/faultctl.log" &&
		mv "$work/graph.json" "$out/graph.json"
}

shown_calls() {
	jq '[.edges[]?.calls // 0 | tonumber] | add // 0' "$out/graph.json"
}

drain() {
	local began=$SECONDS wanted shown=0 before=-1 quiet=0
	drained_seconds=null
	wanted="$(jq .matched "$out/load.json")"
	while ((SECONDS - began < drain_limit)); do
		sample
		if export_graph; then
			shown="$(shown_calls)"
			if ((shown >= wanted)) && [[ "$drained_seconds" == null ]]; then
				drained_seconds=$((SECONDS - began))
			fi
			if ((shown >= wanted && shown == before)) && [[ "$(tail -n 1 "$lag" | cut -f 2)" == 0 ]]; then
				quiet=$((quiet + 1))
			else
				quiet=0
			fi
			before="$shown"
			((quiet < settled_polls)) || break
		fi
		sleep 1
	done
	log "calls in the graph: $shown, confirmed $wanted, after $((SECONDS - began)) s"
}

stop_program() {
	local name
	for name in "${started[@]}"; do
		[[ "$name" == generator ]] || note_early_stop "$name"
	done
	for name in ingester all processor; do
		if running "$name"; then
			stop_unit "$name" TERM || stopped_early+=("$name")
		fi
	done
}

last_stats() {
	local log_file="$out/$1.log"
	if [[ -f "$log_file" ]]; then
		grep '"msg":"pipeline.stats"' "$log_file" | tail -n 1 || true
	fi
}

main() {
	log "$roles, $nodes NATS, $protocol, gzip=$gzip, rate=$rate, workers=$workers, ${duration} s, faults: ${faults:-none}"
	: >"$samples"
	: >"$lag"
	: >"$out/faults.txt"
	write_role_envs
	start_nats
	wait_until "the streams and the token bucket" provisioned
	token="$(as_role tokens tokens issue --tenant default --stdout 2>>"$out/provision.log")"
	start_program
	start_generator
	watch_load
	drain
	stop_program
	last_stats "$([[ "$roles" == all ]] && echo all || echo processor)" >"$out/processor-stats.json"
	last_stats "$([[ "$roles" == all ]] && echo all || echo ingester)" >"$out/ingester-stats.json"
	jq -n --arg roles "$roles" --arg nodes "$nodes" --arg protocol "$protocol" --arg gzip "$gzip" --arg rate "$rate" \
		--arg workers "$workers" --arg faults "$faults" --arg drained "$drained_seconds" \
		--arg stopped "${stopped_early[*]-}" --arg expect "$expect" \
		--arg program_cpus "$program_cpus" --arg nats_cpus "$nats_cpus" --arg generator_cpus "$generator_cpus" \
		--arg shared "$shared_cores" --arg injected "$(cut -d ' ' -f 2 "$out/faults.txt" | paste -sd ' ' -)" \
		'{$roles, nodes: ($nodes | tonumber), $protocol, gzip: ($gzip == "true"), rate: ($rate | tonumber),
		workers: ($workers | tonumber), $faults, drain_seconds: ($drained | fromjson), $stopped, $expect,
		$injected, bound_to: {program: $program_cpus, nats: $nats_cpus, generator: $generator_cpus, shared: $shared}}' >"$out/run.json"
	hack/load-verdict.sh "$out"
}

main
