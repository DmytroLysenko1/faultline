#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=hack/lib.sh
source "$repo_root/hack/lib.sh"
# shellcheck disable=SC2034
script=load

nats_port=4222
monitor_port=8222
route_port=6222
grpc_port=4317
http_port=4318
api_port=8080
ingester_api_port=8081
program_memory=2G
program_heap=1632MiB
nats_memory=512M
nats_heap=400MiB
stop_seconds=30
ready_seconds=120
poll_seconds=0.2
settled_polls=3
cut_mark='"incomplete":true'
cgroup_root=/sys/fs/cgroup/system.slice
started=()
fault_nodes=()
stopped=()

read_settings() {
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
	case "$roles" in
	all) program_units=(all) ;;
	apart) program_units=(ingester processor) ;;
	*) fail "LOAD_ROLES must be all or apart, not $roles" ;;
	esac
}

check_ports() {
	local port node ports=("$grpc_port" "$http_port" "$api_port" "$ingester_api_port")
	for ((node = 0; node < nodes; node++)); do
		ports+=($((nats_port + node)) $((monitor_port + node)) $((route_port + node)))
	done
	for port in "${ports[@]}"; do
		port_free "$port" || fail "port $port is taken"
	done
}

start_unit() {
	local name="$1" cpus="$2" memory="$3" env_file="$4"
	shift 4
	[[ " ${started[*]-} " == *" $name "* ]] || started+=("$name")
	touch "$out/$name.log"
	# shellcheck disable=SC2016
	sudo systemd-run --quiet --expand-environment=no --unit="load-$name.service" \
		--uid="$(id -u)" --gid="$(id -g)" \
		-p AllowedCPUs="$cpus" -p MemoryMax="$memory" -p MemorySwapMax=0 \
		-p CPUAccounting=yes -p MemoryAccounting=yes -p IOAccounting=yes \
		-p TimeoutStopSec="$stop_seconds" -p LimitNOFILE=65536 -p WorkingDirectory="$repo_root" \
		-p StandardOutput="append:$out/$name.log" -p StandardError="append:$out/$name.log" \
		-- bash -c 'set -a; source "$1"; set +a; shift; exec "$@"' "$name" "$env_file" "$@"
}

state_of() {
	systemctl show --property=ActiveState --value "load-$1.service"
}

running() {
	local state
	state="$(state_of "$1")" || fail "systemd does not tell the state of $1"
	case "$state" in
	active | activating | deactivating) return 0 ;;
	inactive | failed) return 1 ;;
	*) fail "$1 is in an unknown state: '$state'" ;;
	esac
}

end_unit() {
	local action
	for action in "kill --signal=KILL" stop reset-failed; do
		# shellcheck disable=SC2086
		sudo systemctl $action "load-$1.service" 2>/dev/null || true
	done
}

note_death() {
	running "$1" || stopped+=("$1")
}

kill_unit() {
	note_death "$1"
	end_unit "$1"
	! running "$1" || fail "$1 still runs after KILL"
}

clean_up() {
	local code=$? name
	for name in ${started[@]+"${started[@]}"}; do
		end_unit "$name"
	done
	rm -rf "$work" || log "$work is not removed"
	exit "$code"
}

wait_until() {
	local what="$1" until=$((SECONDS + ready_seconds))
	shift
	while ((SECONDS < until)); do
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
		urls+=("nats://127.0.0.1:$(($1 + node))")
	done
	(IFS=, && echo "${urls[*]}")
}

write_nats_conf() {
	local node="$1"
	nats_conf "$work/store-$node" $((nats_port + node))
	printf 'server_name: nats-%d\nhttp: 127.0.0.1:%d\n' "$node" $((monitor_port + node))
	((nodes == 1)) || printf 'cluster {\n  name: load\n  listen: 127.0.0.1:%d\n  routes: [%s]\n}\n' \
		$((route_port + node)) "$(nats_urls "$route_port")"
}

start_nats_node() {
	start_unit "nats-$1" "$nats_cpus" "$nats_memory" "$work/nats.env" "$tools/nats-server" --config "$work/nats-$1.conf"
}

start_nats() {
	local node
	echo "GOMEMLIMIT=$nats_heap" >"$work/nats.env"
	for ((node = 0; node < nodes; node++)); do
		write_nats_conf "$node" >"$work/nats-$node.conf"
		start_nats_node "$node"
	done
	for ((node = 0; node < nodes; node++)); do
		wait_until "nats-$node" answers "http://127.0.0.1:$((monitor_port + node))/healthz?js-enabled-only=true"
	done
}

write_program_envs() {
	local env_file
	"$program/natsaccounts" -out "$work/accounts" >"$work/accounts.env"
	write_role_envs "$work" "$(nats_urls "$nats_port")" load
	for env_file in "$work"/*.env; do
		printf 'STREAM_REPLICAS=%d\nGOMEMLIMIT=%s\n' "$nodes" "$program_heap" >>"$env_file"
	done
	echo "API_ADDR=127.0.0.1:$ingester_api_port" >>"$work/ingester.env"
}

provisioned() {
	as_role "$work" provisioner "$program/faultline" provision >>"$out/provision.log" 2>&1 &&
		as_role "$work" tokens "$program/faultline" tokens init >>"$out/provision.log" 2>&1
}

start_program_unit() {
	local cpus="$1_cpus"
	start_unit "$1" "${!cpus}" "$program_memory" "$work/$1.env" "$program/faultline" "$1"
}

start_program() {
	local name port
	for name in "${program_units[@]}"; do
		start_program_unit "$name"
	done
	for name in "${program_units[@]}"; do
		port="$api_port"
		[[ "$name" != ingester ]] || port="$ingester_api_port"
		wait_until "$name" answers "http://127.0.0.1:$port/readyz"
	done
}

issue_token() {
	local token
	token="$(as_role "$work" tokens "$program/faultline" tokens issue --tenant default --stdout 2>>"$out/provision.log")"
	printf 'INGEST_TOKEN=%q\nLOAD_RESULT=%q\n' "$token" "$out/load.json" >"$work/generator.env"
}

start_generator() {
	local port="$grpc_port"
	[[ "$protocol" == grpc ]] || port="$http_port"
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
	group="$cgroup_root/load-$name.service"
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
	' "${files[@]}" >>"$out/samples.tsv" 2>/dev/null || true
}

streams() {
	local node answer
	for ((node = 0; node < nodes; node++)); do
		answer="$(curl -fsS --max-time 1 \
			"http://127.0.0.1:$((monitor_port + node))/jsz?accounts=true&streams=true&consumers=true" 2>/dev/null)" || continue
		jq -c '.account_details[]?.stream_detail[]?' <<<"$answer"
	done
}

sample() {
	local at name
	at="$(milliseconds)"
	for name in "${started[@]}"; do
		sample_unit "$name" "$at"
	done
	streams | jq -rs --arg at "$at" '
		def highest(values): [values] | max // -1;
		[$at, highest(.[] | select(.name | startswith("SPANS_")) | .consumer_detail[]?.num_pending),
		highest(.[] | select(.name == "DLQ") | .state.messages)] | @tsv' >>"$out/lag.tsv"
}

stream_leader() {
	streams | jq -rs 'map(select(.name | startswith("SPANS_")) | .cluster.leader // empty) | first // empty'
}

inject() {
	local fault="$1" node=nats-0
	log "fault: $fault"
	case "$fault" in
	kill-processor | kill-all)
		kill_unit "${fault#kill-}"
		start_program_unit "${fault#kill-}"
		;;
	stop-nats)
		((nodes == 1)) || node="$(stream_leader)"
		[[ -n "$node" ]] || fail "the leading NATS node is unknown, nothing is stopped"
		kill_unit "$node"
		fault_nodes+=("${node#nats-}")
		;;
	start-nats)
		((${#fault_nodes[@]} > 0)) || fail "no NATS node is stopped, nothing to start"
		for node in "${fault_nodes[@]}"; do
			start_nats_node "$node"
		done
		fault_nodes=()
		;;
	*) fail "unknown fault $fault" ;;
	esac
	echo "$(milliseconds) $fault" >>"$out/faults.txt"
}

watch_load() {
	local began=$SECONDS planned=() at=0 next
	read -r -a planned <<<"$faults"
	while running generator; do
		sample
		next="${planned[at]-}"
		if [[ -n "$next" ]] && ((SECONDS - began >= ${next%%:*})); then
			inject "${next#*:}"
			at=$((at + 1))
		fi
		sleep 1
	done
	[[ "$(state_of generator)" == inactive && -s "$out/load.json" ]] ||
		fail "the generator failed or gave no result, see $out/generator.log"
}

export_graph() {
	"$tools/faultctl" graph export -o json --timeout 1m --server "http://127.0.0.1:$api_port" >"$work/graph.json" 2>>"$out/faultctl.log" &&
		mv "$work/graph.json" "$out/graph.json"
}

drain() {
	local began=$SECONDS wanted shown=0 quiet=0
	drained_seconds=null
	wanted="$(jq .matched "$out/load.json")"
	while ((quiet < settled_polls && SECONDS - began < drain_limit)); do
		sleep 1
		sample
		export_graph || continue
		shown="$(jq '[.edges[]?.calls // 0 | tonumber] | add // 0' "$out/graph.json")"
		if ((shown >= wanted)) && [[ "$drained_seconds" == null ]]; then
			drained_seconds=$((SECONDS - began))
		fi
		quiet=$((quiet + 1))
		if ((shown < wanted)) || [[ "$(tail -n 1 "$out/lag.tsv" | cut -f 2)" != 0 ]]; then
			quiet=0
		fi
	done
	log "calls in the graph: $shown, confirmed $wanted, after $((SECONDS - began)) s"
}

stop_program() {
	local name
	for name in "${started[@]}"; do
		[[ "$name" == generator ]] || note_death "$name"
	done
	for name in "${program_units[@]}"; do
		sudo systemctl stop "load-$name.service" 2>/dev/null || true
		[[ "$(state_of "$name")" == inactive ]] || stopped+=("$name on TERM")
		if grep -q "$cut_mark" "$out/$name.log"; then
			log "the stop budget of $name cut its final statistics, the line is not used and final_stats will not pass"
		fi
	done
}

last_stats() {
	grep '"msg":"pipeline.stats"' "$out/$1.log" | grep -v "$cut_mark" | tail -n 1 || true
}

describe_run() {
	jq -n --arg roles "$roles" --arg program_units "${program_units[*]}" --argjson nodes "$nodes" \
		--arg protocol "$protocol" --argjson gzip "$gzip" --argjson rate "$rate" --argjson workers "$workers" \
		--arg planned "$(sed -E 's/[0-9]+://g' <<<"$faults")" --arg injected "$(cut -d ' ' -f 2 "$out/faults.txt" | paste -sd ' ' -)" \
		--argjson drain_seconds "$drained_seconds" --arg stopped "${stopped[*]-}" --arg expect "$expect" \
		--arg all "$all_cpus" --arg ingester "$ingester_cpus" --arg processor "$processor_cpus" \
		--arg nats "$nats_cpus" --arg generator "$generator_cpus" --arg shared "$shared_cores" '
		{$roles, program_units: ($program_units | split(" ")), $nodes, $protocol, $gzip, $rate, $workers,
		$planned, $injected, $drain_seconds, $stopped, $expect,
		bound_to: {$all, $ingester, $processor, $nats, $generator, $shared}}'
}

main() {
	local layout
	if (($# != 1)); then
		echo "usage: $0 <new output directory>, settings come from the environment" >&2
		exit 2
	fi
	[[ "$(uname -s)" == Linux ]] || fail "the load runs only on Linux with systemd"
	read_settings
	check_ports
	mkdir "$1"
	out="$(cd "$1" && pwd)"
	cd "$repo_root"
	layout="$(lscpu -p=CPU,CORE | hack/load-cpus.sh)"
	IFS=$'\t' read -r all_cpus ingester_cpus processor_cpus nats_cpus generator_cpus shared_cores <<<"$layout"
	work="$(mktemp -d "${TMPDIR:-/tmp}/load.XXXXXX")"
	trap clean_up EXIT
	trap 'exit 143' INT TERM
	log "$roles, $nodes NATS, $protocol, gzip=$gzip, rate=$rate, workers=$workers, ${duration} s, faults: ${faults:-none}"
	touch "$out/samples.tsv" "$out/lag.tsv" "$out/faults.txt"
	write_program_envs
	start_nats
	wait_until "the streams and the token bucket" provisioned
	issue_token
	start_program
	start_generator
	watch_load
	drain
	stop_program
	last_stats "${program_units[0]}" >"$out/ingester-stats.json"
	last_stats "${program_units[${#program_units[@]} - 1]}" >"$out/processor-stats.json"
	describe_run >"$out/run.json"
	hack/load-verdict.sh "$out"
}

[[ "${BASH_SOURCE[0]}" != "$0" ]] || main "$@"
