#!/usr/bin/env bash
set -euo pipefail

if (($# != 2)); then
	echo "usage: $0 loss|forms|steps|parts <new output directory>" >&2
	exit 2
fi
scenario="$1"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$2"
results="$(cd "$2" && pwd)"
cd "$repo_root"
# shellcheck source=hack/lib.sh
source hack/lib.sh
# shellcheck disable=SC2034
script=load

base="${LOAD_BASE:?commit to compare with}"
head="${LOAD_HEAD:-HEAD}"
rounds="${LOAD_ROUNDS:-6}"
loss_repeats="${LOAD_LOSS_REPEATS:-3}"
step_rates="${LOAD_STEPS:-50 100 150 200 250 300 350}"
step_repeats="${LOAD_STEP_REPEATS:-2}"
part_rounds="${LOAD_PART_ROUNDS:-10}"
forms="${LOAD_FORMS:-grpc:true:4 grpc:false:4 http:true:4 http:false:4 http:true:1}"
trees="$(mktemp -d "${TMPDIR:-/tmp}/load-trees.XXXXXX")"
failed=0
outside_shown=100

clean_up() {
	git worktree remove --force "$trees/base" 2>/dev/null || true
	git worktree remove --force "$trees/head" 2>/dev/null || true
	rm -rf "$trees"
}
trap clean_up EXIT

check_out() {
	local version
	base="$(git rev-parse --verify --end-of-options "$base^{commit}")"
	head="$(git rev-parse --verify --end-of-options "$head^{commit}")"
	for version in base head; do
		git worktree add --detach --quiet "$trees/$version" "${!version}"
	done
	printf 'base %s\nhead %s\n' "$base" "$head" | tee "$results/versions.txt"
}

build() {
	local version
	export CGO_ENABLED=0 LOAD_TOOLS="$trees/tools"
	mkdir -p "$LOAD_TOOLS"
	go build -trimpath -ldflags=-w -o "$LOAD_TOOLS/" github.com/nats-io/nats-server/v2 ./hack/loadgen ./cmd/faultctl
	for version in base head; do
		mkdir -p "$trees/bin/$version"
		(cd "$trees/$version" && go build -trimpath -ldflags=-w -o "$trees/bin/$version/" ./cmd/faultline ./hack/natsaccounts)
	done
}

measure() {
	local version="$1" name="$2"
	echo "$name" >>"$results/runs.txt"
	if ! env LOAD_PROGRAM="$trees/bin/$version" "${@:3}" hack/load-run.sh "$results/$name"; then
		log "FAILED: $name"
		failed=1
	fi
}

run_loss() {
	local repeat
	for ((repeat = 1; repeat <= loss_repeats; repeat++)); do
		measure head "loss-replicated-$repeat" LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_RATE=25 LOAD_DURATION=120 \
			LOAD_FAULTS="20:kill-processor 70:stop-nats 90:start-nats"
		measure head "loss-one-nats-$repeat" LOAD_ROLES=all LOAD_RATE=45 LOAD_DURATION=100 \
			LOAD_FAULTS="20:kill-all 60:stop-nats 70:start-nats" LOAD_EXPECT=retries
		measure head "loss-overload-$repeat" LOAD_ROLES=all LOAD_WORKERS=4 LOAD_RATE=1000 \
			LOAD_DURATION=60 LOAD_EXPECT=late
		measure head "loss-refusals-$repeat" LOAD_ROLES=apart LOAD_WORKERS=20 LOAD_RATE=1000 \
			LOAD_DURATION=60 LOAD_EXPECT=refusals
	done
}

bench_line() {
	local version="$1" name="$2" form="$3" line=""
	if [[ -f "$results/$name/result.json" ]]; then
		line="$(bench_values "$form" "$results/$name/result.json")"
	fi
	if [[ -z "$line" ]]; then
		not_compared "$name is not in the comparison: the run was not right or its CPU, memory or latency was not measured"
		failed=1
		return
	fi
	echo "$line" >>"$results/bench-$version.txt"
}

bench_values() {
	jq -r --arg form "$1" '.units.all.peak_mib as $peak
		| select(.passed and .spans_per_second > 0 and .p99_ms > 0 and .spans_per_cpu_second != null and $peak != null) | [
		"BenchmarkLoad/form=\($form)", "1",
		.spans_per_cpu_second, "spans/cpu-s", .spans_per_second, "spans/s", .p99_ms, "p99-ms", $peak, "peak-MiB"
	] | map(tostring) | join(" ")' "$2"
}

run_forms() {
	local round form version protocol gzip workers name order
	for ((round = 1; round <= rounds; round++)); do
		order=(base head)
		((round % 2 == 1)) || order=(head base)
		for form in $forms; do
			IFS=: read -r protocol gzip workers <<<"$form"
			for version in "${order[@]}"; do
				name="$protocol-gzip-$gzip-clients-$workers-$version-$round"
				measure "$version" "$name" LOAD_PROTOCOL="$protocol" LOAD_GZIP="$gzip" LOAD_WORKERS="$workers"
				bench_line "$version" "$name" "$protocol-gzip-$gzip-clients-$workers"
			done
		done
	done
	compare "$results/bench-base.txt" "$results/bench-head.txt"
}

run_steps() {
	local repeat roles rate
	for ((repeat = 1; repeat <= step_repeats; repeat++)); do
		for roles in all apart; do
			for rate in $step_rates; do
				measure head "steps-$roles-$rate-$repeat" LOAD_ROLES="$roles" LOAD_RATE="$rate" LOAD_DURATION=35
			done
		done
	done
}

parts() {
	cat <<'PARTS'
internal/infrastructure/natsjs/record ^BenchmarkDecode
internal/infrastructure/natsjs/journal ^BenchmarkAppend$
internal/domain/topology ^(BenchmarkWriteCheckpoint|BenchmarkBuilderApplyPerSpan)$
internal/domain/topology/graph ^BenchmarkCurrentView$
pkg/sketch ^BenchmarkWriteCheckpointWorstCase$
internal/interfaces/otlp ^BenchmarkExportHTTP$
PARTS
}

part_binary() {
	echo "$trees/bin/$1/${2//\//-}.test"
}

not_compared() {
	echo "$*" >>"$results/not-compared.txt"
}

build_part() {
	local version="$1" package="$2"
	if (cd "$trees/$version" && go test -c -o "$(part_binary "$version" "$package")" "./$package") >>"$results/parts-build.txt" 2>&1; then
		return
	fi
	not_compared "$package does not build in $version, see parts-build.txt"
	[[ "$version" == base ]] || failed=1
	return 1
}

take_part() {
	local package="$1" pattern="$2" file found=""
	for file in "$trees/head/$package"/*bench_test.go; do
		[[ ! -f "$file" ]] || cp "$file" "$trees/base/$package/"
	done
	if ! build_part base "$package" || ! build_part head "$package"; then
		return
	fi
	found="$("$(part_binary base "$package")" -test.list "$pattern")
$("$(part_binary head "$package")" -test.list "$pattern")"
	found="$(sort <<<"$found" | uniq -d | paste -sd '|' -)"
	if [[ -z "$found" ]]; then
		not_compared "$package has no benchmark $pattern in both versions"
		return
	fi
	echo "$package ^($found)\$" >>"$trees/parts.txt"
}

measure_part() {
	local version="$1" package="$2" pattern="$3"
	if ! (cd "$trees/$version/$package" && GOMAXPROCS=2 "$(part_binary "$version" "$package")" -test.run '^$' \
		-test.bench "$pattern" -test.benchmem -test.benchtime "${LOAD_PART_TIME:-1s}" </dev/null) >"$trees/part.txt" ||
		! grep -q '^Benchmark.*ns/op' "$trees/part.txt"; then
		not_compared "$package $pattern, $version, round $round: failed or measured nothing"
		failed=1
	fi
	cat "$trees/part.txt" >>"$results/parts-$version.txt"
}

run_parts() {
	local round version package pattern order
	mkdir -p "$trees/bin/base" "$trees/bin/head"
	: >"$trees/parts.txt"
	while read -r package pattern; do
		take_part "$package" "$pattern"
	done < <(parts)
	for ((round = 1; round <= part_rounds; round++)); do
		order=(base head)
		((round % 2 == 1)) || order=(head base)
		while read -r package pattern; do
			for version in "${order[@]}"; do
				measure_part "$version" "$package" "$pattern"
			done
		done <"$trees/parts.txt"
	done
	compare "$results/parts-base.txt" "$results/parts-head.txt"
}

compare() {
	if [[ ! -s "$1" || ! -s "$2" ]]; then
		not_compared "no comparison: one version has no measurements"
		failed=1
		return
	fi
	go tool benchstat base="$1" head="$2" >"$results/benchstat.txt"
}

describe_machine() {
	if ! command -v lscpu >/dev/null; then
		uname -a
		return
	fi
	lscpu | grep -E 'Model name|^CPU\(s\)|Thread'
	lscpu -e=CPU,CORE
	[[ "$scenario" == parts ]] || lscpu -p=CPU,CORE | hack/load-cpus.sh | awk -F'\t' '
		{ printf "program on CPUs %s (apart: ingester %s, processor %s), NATS on %s, generator on %s\n%s\n", $1, $2, $3, $4, $5, $6 }'
}

summary() {
	local name file
	echo "## $scenario"
	# shellcheck disable=SC2016
	printf '\n```\n%s\n%s\n```\n\n' "$(cat "$results/versions.txt")" "$(cat "$results/machine.txt")"
	if [[ -s "$results/runs.txt" ]]; then
		echo "| run | right | confirmed requests | unknown requests | spans/s | MB/s | p50 ms | p99 ms | program CPUs | spans per CPU second | NATS CPUs | generator CPUs | lag growth, records/s | drain s | retries | halves evicted | stopped by |"
		echo "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
		while read -r name; do
			file="$results/$name/result.json"
			if [[ ! -s "$file" ]]; then
				echo "| $name | NO: the run ended without a result, see its log |"
				continue
			fi
			jq -r --arg name "$name" '
				"| " + ([$name, (if .passed then "yes" else "NO: " + (.checks | to_entries | map(select(.value != "ok") | "\(.key) \(.value)") | join(", ")) end),
				.requests, .unknown, .spans_per_second, .mb_per_second, .p50_ms, .p99_ms, .program_cpus, .spans_per_cpu_second, .nats_cpus,
				.generator_cpus, .lag_growth_per_second, .drain_seconds, .retries, .evicted,
				(if .limiting == [] then "nothing, the asked rate was reached" else .limiting | join(", ") end)]
				| map(. // "not measured" | tostring) | join(" | ")) + " |"' "$file"
		done <"$results/runs.txt"
		echo
		while read -r name; do
			file="$results/$name/result.json"
			[[ ! -s "$file" ]] || jq -r --arg name "$name" '.outside[]
				| "- \($name): \(.edge) shows \(.shown) calls, allowed \(.least) to \(.most)"' "$file"
		done <"$results/runs.txt" | head -n "$outside_shown"
	fi
	if [[ -s "$results/not-compared.txt" ]]; then
		printf '\nNot compared:\n\n'
		sed 's/^/- /' "$results/not-compared.txt"
	fi
	if [[ -f "$results/benchstat.txt" ]]; then
		# shellcheck disable=SC2016
		printf '\n```\n%s\n```\n' "$(cat "$results/benchstat.txt")"
	fi
}

main() {
	case "$scenario" in
	loss | forms | steps | parts) ;;
	*) fail "unknown scenario $scenario" ;;
	esac
	hack/load-verdict-probes.sh | tee "$results/probes.txt"
	check_out
	describe_machine >"$results/machine.txt"
	[[ "$scenario" == parts ]] || build
	"run_$scenario"
	summary >"$results/summary.md"
	((failed == 0)) || fail "at least one run was wrong or not measured, see summary.md"
}

main
