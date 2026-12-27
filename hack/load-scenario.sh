#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=hack/lib.sh
source "$repo_root/hack/lib.sh"
# shellcheck disable=SC2034
script=load

# shellcheck disable=SC2034
base="${LOAD_BASE:-}"
# shellcheck disable=SC2034
head="${LOAD_HEAD:-HEAD}"
rounds="${LOAD_ROUNDS:-6}"
loss_repeats="${LOAD_LOSS_REPEATS:-3}"
step_rates="${LOAD_STEPS:-100 200 300 350 400 450 500}"
step_repeats="${LOAD_STEP_REPEATS:-2}"
part_rounds="${LOAD_PART_ROUNDS:-10}"
forms="${LOAD_FORMS:-grpc:true:4 grpc:false:4 http:true:4 http:false:4 http:true:1}"
run_limit=600
failed=0

clean_up() {
	git worktree remove --force "$trees/base" 2>/dev/null || true
	git worktree remove --force "$trees/head" 2>/dev/null || true
	rm -rf "$trees"
}

check_out() {
	local version commit
	for version in "$@"; do
		commit="$(git rev-parse --verify --end-of-options "${!version}^{commit}")"
		git worktree add --detach --quiet "$trees/$version" "$commit"
		echo "$version $commit" | tee -a "$results/about.txt"
	done
}

build() {
	local version
	export CGO_ENABLED=0 LOAD_TOOLS="$trees/tools"
	mkdir "$LOAD_TOOLS"
	go build -o "$LOAD_TOOLS/" github.com/nats-io/nats-server/v2 ./hack/loadgen ./cmd/faultctl
	for version in "$@"; do
		mkdir -p "$trees/bin/$version"
		(cd "$trees/$version" && go build -trimpath -ldflags="-w" -o "$trees/bin/$version/" ./cmd/faultline ./hack/natsaccounts)
	done
}

measure() {
	local version="$1" name="$2" code=0
	echo "$name" >>"$results/runs.txt"
	timeout --kill-after=60 "$run_limit" env LOAD_PROGRAM="$trees/bin/$version" "${@:3}" \
		hack/load-run.sh "$results/$name" || code=$?
	echo "$code" >"$results/$name.exit"
	((code != 0)) || return 0
	log "FAILED with exit code $code: $name"
	failed=1
}

run_loss() {
	local repeat
	check_out head
	build head
	for ((repeat = 1; repeat <= loss_repeats; repeat++)); do
		measure head "loss-replicated-$repeat" LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_RATE=25 LOAD_DURATION=120 \
			LOAD_FAULTS="20:kill-processor 70:stop-nats 90:start-nats"
		measure head "loss-one-nats-$repeat" LOAD_ROLES=all LOAD_RATE=45 LOAD_DURATION=100 \
			LOAD_FAULTS="20:kill-all 60:stop-nats 70:start-nats" LOAD_EXPECT=retries
		measure head "loss-overload-$repeat" LOAD_ROLES=all LOAD_WORKERS=4 LOAD_RATE=1000 \
			LOAD_DURATION=60 LOAD_EXPECT=overload
		measure head "loss-refusals-$repeat" LOAD_ROLES=apart LOAD_WORKERS=20 LOAD_RATE=1000 \
			LOAD_DURATION=60 LOAD_EXPECT=refusals
	done
}

bench_line() {
	local version="$1" name="$2" form="$3" line=""
	if [[ "$(cat "$results/$name.exit")" == 0 ]]; then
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

order_of_round() {
	if (($1 % 2 == 1)); then
		echo base head
		return
	fi
	echo head base
}

run_forms() {
	local round form version protocol gzip workers name
	check_out base head
	build base head
	for ((round = 1; round <= rounds; round++)); do
		for form in $forms; do
			IFS=: read -r protocol gzip workers <<<"$form"
			for version in $(order_of_round "$round"); do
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
	check_out head
	build head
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
	failed=1
	return 1
}

take_part() {
	local package="$1" pattern="$2" file name in_base in_head found
	if [[ ! -d "$trees/base/$package" ]]; then
		not_compared "$package is not in base"
		return
	fi
	for file in "$trees/head/$package"/*bench_test.go; do
		[[ ! -f "$file" ]] || cp "$file" "$trees/base/$package/"
	done
	if ! build_part base "$package" || ! build_part head "$package"; then
		return
	fi
	in_base="$("$(part_binary base "$package")" -test.list "$pattern")"
	in_head="$("$(part_binary head "$package")" -test.list "$pattern")"
	for name in $(sort <<<"$in_base"$'\n'"$in_head" | uniq -u); do
		not_compared "$package $name is in one version only"
	done
	found="$(sort <<<"$in_base"$'\n'"$in_head" | uniq -d | paste -sd '|' -)"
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
	local round version package pattern
	check_out base head
	mkdir -p "$trees/bin/base" "$trees/bin/head"
	: >"$trees/parts.txt"
	while read -r package pattern; do
		take_part "$package" "$pattern"
	done < <(parts)
	for ((round = 1; round <= part_rounds; round++)); do
		while read -r package pattern; do
			for version in $(order_of_round "$round"); do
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
	if ! go tool benchstat base="$1" head="$2" >"$results/benchstat.txt"; then
		not_compared "benchstat failed, its error is in the log of the job"
		failed=1
	fi
}

describe_machine() {
	lscpu | grep -E 'Model name|^CPU\(s\)|Thread'
	lscpu -e=CPU,CORE
	lscpu -p=CPU,CORE | hack/load-cpus.sh | awk -F'\t' '
		{ printf "all on CPUs %s (apart: ingester %s, processor %s), NATS on %s, generator on %s\n%s\n", $1, $2, $3, $4, $5, $6 }'
}

main() {
	if (($# != 2)) || ! declare -F "run_$1" >/dev/null; then
		echo "usage: $0 $(compgen -A function run_ | sed 's/^run_//' | paste -sd '|' -) <new output directory>" >&2
		exit 2
	fi
	mkdir "$2"
	results="$(cd "$2" && pwd)"
	cd "$repo_root"
	trees="$(mktemp -d "${TMPDIR:-/tmp}/load-trees.XXXXXX")"
	trap clean_up EXIT
	echo "scenario $1" >"$results/about.txt"
	describe_machine >>"$results/about.txt"
	"run_$1"
	touch "$results/finished"
	((failed == 0)) || fail "at least one run was wrong or not measured"
}

[[ "${BASH_SOURCE[0]}" != "$0" ]] || main "$@"
