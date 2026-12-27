#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=hack/load-probes-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/load-probes-lib.sh" "$@"

# shellcheck disable=SC2016
lists='[[ "$1" != -test.list ]] || { echo BenchmarkDecode && exit; }'
# shellcheck disable=SC2016
one_more='[[ "$1" != -test.list ]] || { echo BenchmarkDecode && { [[ "$0" == */base/* ]] || echo BenchmarkDecodeNew; } && exit; }'
sha=0123456789012345678901234567890123456789

# shellcheck disable=SC2317,SC2329
stand_in_for_the_tools() {
	lscpu() {
		case "${1:-}" in
		"") printf 'Model name: test\nCPU(s): 4\n' ;;
		*) printf '%b' "$four_cpus" ;;
		esac
	}
	git() {
		echo "git $*" >>"$box/built"
		case "$1 $2" in
		"rev-parse --verify") echo "$sha" ;;
		"worktree add")
			mkdir -p "$5/internal/infrastructure/natsjs/record" "$5/internal/domain/topology"
			[[ "$5" == */base ]] || mkdir -p "$5/pkg/sketch"
			;;
		esac
	}
	go() {
		echo "in ${PWD##*/}: CGO_ENABLED=${CGO_ENABLED-} go $*" >>"$box/built"
		case "$1 $2" in
		"test -c")
			[[ "${PWD##*/} $*" != "$breaks "*topology* ]] || return 1
			# shellcheck disable=SC2016
			printf '#!/usr/bin/env bash\necho "${0##*bin/} in $PWD: GOMAXPROCS=${GOMAXPROCS-} $*" >>"%s/benchmarks"\n%s\n' "$box" "$benchmark" >"$4"
			chmod +x "$4"
			;;
		"tool benchstat") echo "a table" && return "$benchstat_code" ;;
		esac
	}
	timeout() {
		local out="${*: -1}" name="${*: -1}"
		name="${name##*/}"
		echo "$*" >>"$box/started"
		mkdir "$out"
		[[ "$name" != "$cut" ]] || return "$cut_code"
		[[ "$name" != "$torn" ]] || { echo '{"passed": tr' >"$out/result.json" && return 3; }
		[[ "$name" != "$killed" ]] || kill_the_job
		[[ "$name" != "$fails" ]] || return 3
		jq "$result" "$report" >"$out/result.json"
		jq -e .passed "$out/result.json" >/dev/null || return
		[[ "$name" != "$late" ]] || return 124
	}
	kill_the_job() { exit 143; }
}

scenario() {
	local name="$1"
	chosen "$name" || return 0
	shift
	box="$cases/${name// /-}"
	mkdir "$box"
	code=0
	set +e
	(
		set -e
		cut="" cut_code=124 killed="" fails="" torn="" late="" breaks="" result=. benchstat_code=0
		benchmark="$lists; echo BenchmarkDecode 1 5 ns/op"
		export LOAD_BASE=base LOAD_LOSS_REPEATS=1 LOAD_ROUNDS=2 LOAD_FORMS=http:true:1 LOAD_STEPS=100 LOAD_STEP_REPEATS=1 LOAD_PART_ROUNDS=2
		# shellcheck disable=SC2163
		(($# == 1)) || export "${@:2}"
		# shellcheck source=hack/load-scenario.sh
		source hack/load-scenario.sh
		stand_in_for_the_tools
		main "$1" "$box/results"
	) >"$box/stdout" 2>"$box/stderr"
	code=$?
	set -e
	summary="$(hack/load-summary.sh "$box/results")"
}

started() {
	local version="$1" name="$2"
	shift 2
	echo "--kill-after=60 600 env LOAD_PROGRAM=TREES/bin/$version $* hack/load-run.sh ./results/$name"
}

compiled() {
	echo "in $1: CGO_ENABLED= go test -c -o TREES/bin/$1/${2//\//-}.test ./$2"
}

benched() {
	local version="$1" folder="$2" pattern="$3"
	echo "$version/${folder//\//-}.test in REPO: GOMAXPROCS= -test.list $pattern"
	echo "$version/${folder//\//-}.test in TREES/$version/$folder: GOMAXPROCS=2 -test.run ^\$ -test.bench ^(BenchmarkDecode)\$ -test.benchmem -test.benchtime 1s"
}

shows() {
	said "$1" "$3" "$(grep -E "$2" <<<"$summary" | paste -sd '~' - || true)"
}

row="| 10 | 0 | 3 | 50 | 5 | 1.3 | 2.3 | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | nothing, the asked rate was reached |"

scenario "a right loss" loss
if chosen; then
	said "a right scenario passes" 0 "$code"
	shows "each run has a row" '^\| loss-(replicated|refusals)' "| loss-replicated-1 | yes $row~| loss-refusals-1 | yes $row"
	shows "a finished scenario has no warning" 'stopped before' ""
	said "loss builds only the head" "git rev-parse --verify --end-of-options HEAD^{commit}
git worktree add --detach --quiet TREES/head $sha
in REPO: CGO_ENABLED=0 go build -o TREES/tools/ github.com/nats-io/nats-server/v2 ./hack/loadgen ./cmd/faultctl
in head: CGO_ENABLED=0 go build -trimpath -ldflags=-w -o TREES/bin/head/ ./cmd/faultline ./hack/natsaccounts
git worktree remove --force TREES/base
git worktree remove --force TREES/head" "$(plain "$box/built")"
	said "the settings of every run of loss" "$(
		started head loss-replicated-1 LOAD_ROLES=apart LOAD_NATS_NODES=3 LOAD_RATE=25 LOAD_DURATION=120 \
			LOAD_FAULTS=20:kill-processor 70:stop-nats 90:start-nats
		started head loss-one-nats-1 LOAD_ROLES=all LOAD_RATE=45 LOAD_DURATION=100 \
			LOAD_FAULTS=20:kill-all 60:stop-nats 70:start-nats LOAD_EXPECT=retries
		started head loss-overload-1 LOAD_ROLES=all LOAD_WORKERS=4 LOAD_RATE=1000 LOAD_DURATION=60 LOAD_EXPECT=overload
		started head loss-refusals-1 LOAD_ROLES=apart LOAD_WORKERS=20 LOAD_RATE=1000 LOAD_DURATION=60 LOAD_EXPECT=refusals
	)" "$(plain "$box/started")"
fi
scenario "one run is cut" loss cut=loss-one-nats-1
if chosen; then
	said "a cut run fails the scenario" 1 "$code"
	shows "a cut run is named and the next ones are there" '^\| loss-(one|over)' "| loss-one-nats-1 | NO: no result, cut, the run took too long |~| loss-overload-1 | yes $row"
fi
scenario "one run is killed" loss cut=loss-one-nats-1 cut_code=137
if chosen; then
	shows "a killed run is not called too long" '^\| loss-one' "| loss-one-nats-1 | NO: no result, the run was killed |"
fi
scenario "one run is cut after its verdict" loss late=loss-one-nats-1
if chosen; then
	said "a run that is cut after its verdict fails the scenario" 1 "$code"
	shows "the exit code beside a right count is named" '^\| loss-one' "| loss-one-nats-1 | NO: the count is right, but cut, the run took too long $row"
fi
scenario "a run of forms is cut after its verdict" forms late=http-gzip-true-clients-1-base-1
if chosen; then
	said "a run that is cut after its verdict is not compared" "http-gzip-true-clients-1-base-1 is not in the comparison: the run was not right or its CPU, memory or latency was not measured" \
		"$(cat "$box/results/not-compared.txt")"
fi
scenario "one result is torn" loss torn=loss-one-nats-1
if chosen; then
	shows "a torn result does not end the table" '^\| loss-(one|over)' "| loss-one-nats-1 | NO: no result, exit code 3, see the log of the job |~| loss-overload-1 | yes $row"
fi
scenario "one run ends without a result" loss fails=loss-one-nats-1
if chosen; then
	shows "a failed run is named with its code" '^\| loss-one' "| loss-one-nats-1 | NO: no result, exit code 3, see the log of the job |"
fi
scenario "the job is stopped" loss killed=loss-overload-1
if chosen; then
	shows "the run it was stopped in and the missing rest are named" '^\| loss-over|stopped before' \
		"| loss-overload-1 | NO: no result, the job was stopped in this run |~**The job was stopped before its end: what would come next is missing here.**"
fi
scenario "a wrong run" loss result='.passed = false | .failed = "edges=wrong" | .p99_ms = null | .limiting = ["disk", "NATS CPU"] | .outside = [range(60) | {edge: "a -> \(.)", shown: 1, sent: 2}]'
if chosen; then
	said "a wrong run fails the scenario" 1 "$code"
	shows "a wrong run says why" '^\| loss-one' "| loss-one-nats-1 | NO: edges=wrong ${row/2.3 | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | nothing, the asked rate was reached/not measured | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | disk, NATS CPU}"
	shows "the first hundred wrong edges are shown" '^- .*: a -> 39 shows' "- loss-replicated-1: a -> 39 shows 1 calls, 2 were sent~- loss-one-nats-1: a -> 39 shows 1 calls, 2 were sent"
	said "how many edges are listed" 100 "$(grep -c '^- .*shows' <<<"$summary")"
	shows "the edges left out are counted" '^- and' "- and 140 more, see result.json of the runs"
fi

scenario "forms" forms
if chosen; then
	said "forms build both versions" "git rev-parse --verify --end-of-options base^{commit}
git worktree add --detach --quiet TREES/base $sha
git rev-parse --verify --end-of-options HEAD^{commit}
git worktree add --detach --quiet TREES/head $sha
in REPO: CGO_ENABLED=0 go build -o TREES/tools/ github.com/nats-io/nats-server/v2 ./hack/loadgen ./cmd/faultctl
in base: CGO_ENABLED=0 go build -trimpath -ldflags=-w -o TREES/bin/base/ ./cmd/faultline ./hack/natsaccounts
in head: CGO_ENABLED=0 go build -trimpath -ldflags=-w -o TREES/bin/head/ ./cmd/faultline ./hack/natsaccounts
in REPO: CGO_ENABLED=0 go tool benchstat base=./results/bench-base.txt head=./results/bench-head.txt
git worktree remove --force TREES/base
git worktree remove --force TREES/head" "$(plain "$box/built")"
	said "the settings of every run of forms" "$(
		started base http-gzip-true-clients-1-base-1 LOAD_PROTOCOL=http LOAD_GZIP=true LOAD_WORKERS=1
		started head http-gzip-true-clients-1-head-1 LOAD_PROTOCOL=http LOAD_GZIP=true LOAD_WORKERS=1
		started head http-gzip-true-clients-1-head-2 LOAD_PROTOCOL=http LOAD_GZIP=true LOAD_WORKERS=1
		started base http-gzip-true-clients-1-base-2 LOAD_PROTOCOL=http LOAD_GZIP=true LOAD_WORKERS=1
	)" "$(plain "$box/started")"
	said "the order turns each round" "base-1 head-1 head-2 base-2" "$(sed 's/.*-1-//' "$box/results/runs.txt" | paste -sd ' ' -)"
	said "a line for benchstat" "BenchmarkLoad/form=http-gzip-true-clients-1 1 50 spans/cpu-s 50 spans/s 2.3 p99-ms 900 peak-MiB" "$(sort -u "$box/results/bench-head.txt")"
	shows "the comparison is shown" 'a table' "a table"
fi
for left_out in '.passed = false' '.spans_per_second = 0' '.p99_ms = 0' '.spans_per_cpu_second = null' '.units.all.peak_mib = null'; do
	scenario "forms with $left_out" forms result="$left_out"
	if chosen; then
		said "left out of the comparison: $left_out" "1, 0 lines" "$code, $(cat "$box/results"/bench-*.txt 2>/dev/null | wc -l | tr -d ' ') lines"
	fi
done
scenario "forms with their defaults" forms LOAD_ROUNDS= LOAD_FORMS=
if chosen; then
	said "the default forms and rounds" "grpc-gzip-false-clients-4 12
grpc-gzip-true-clients-4 12
http-gzip-false-clients-4 12
http-gzip-true-clients-1 12
http-gzip-true-clients-4 12" "$(sed -E 's/-(base|head)-.*//' "$box/results/runs.txt" | sort | uniq -c | awk '{ print $2, $1 }')"
fi
scenario "benchstat fails" forms benchstat_code=1
if chosen; then
	said "a failed benchstat fails the scenario" 1 "$code"
	shows "a failed benchstat is named and the runs are there" '^- bench|base-1' "| http-gzip-true-clients-1-base-1 | yes $row~- benchstat failed, its error is in the log of the job"
fi

scenario "steps" steps
if chosen; then
	said "the settings of every run of steps" "$(
		started head steps-all-100-1 LOAD_ROLES=all LOAD_RATE=100 LOAD_DURATION=35
		started head steps-apart-100-1 LOAD_ROLES=apart LOAD_RATE=100 LOAD_DURATION=35
	)" "$(plain "$box/started")"
fi
scenario "steps with their defaults" steps LOAD_STEPS= LOAD_STEP_REPEATS=
if chosen; then
	said "the default steps" "steps-all-100-2 steps-all-200-2 steps-all-300-2 steps-all-350-2 steps-all-400-2 steps-all-450-2 steps-all-500-2" "$(grep '^steps-all-.*-2$' "$box/results/runs.txt" | paste -sd ' ' -)"
fi
scenario "loss with its defaults" loss LOAD_LOSS_REPEATS=
if chosen; then
	said "the default repeats of loss" "loss-refusals-1 loss-refusals-2 loss-refusals-3" "$(grep refusals "$box/results/runs.txt" | paste -sd ' ' -)"
fi

scenario "parts" parts
if chosen; then
	said "the parts are built in both versions" "git rev-parse --verify --end-of-options base^{commit}
git rev-parse --verify --end-of-options HEAD^{commit}
$(
		for folder in internal/infrastructure/natsjs/record internal/domain/topology; do
			compiled base "$folder"
			compiled head "$folder"
		done
	)
in REPO: CGO_ENABLED= go tool benchstat base=./results/parts-base.txt head=./results/parts-head.txt" "$(plain "$box/built" | grep -v worktree)"
	said "how a benchmark is run" "$(
		for version in base head; do
			benched "$version" internal/domain/topology '^(BenchmarkWriteCheckpoint|BenchmarkBuilderApplyPerSpan)$'
			benched "$version" internal/infrastructure/natsjs/record ^BenchmarkDecode
		done
	)" "$(plain "$box/benchmarks" | sort -u)"
	said "a package that base does not have is no failure" 0 "$code"
	shows "a package that base does not have is named" 'pkg/sketch' "- pkg/sketch is not in base"
	said "both versions of a benchmark are measured in turns" "BenchmarkDecode 1 5 ns/op 4, BenchmarkDecode 1 5 ns/op 4" "$(for version in base head; do uniq -c "$box/results/parts-$version.txt" | sed -E 's/^ *([0-9]+) (.*)/\2 \1/'; done | paste -sd ',' - | sed 's/,/, /')"
fi
scenario "a benchmark that fails" parts benchmark="$lists; exit 1"
if chosen; then
	said "a failed benchmark fails the scenario" 1 "$code"
fi
for version in base head; do
	scenario "a part that does not build in $version" parts breaks="$version"
	if chosen; then
		said "a part that does not build in $version fails the scenario" "1, internal/domain/topology does not build in $version, see parts-build.txt" \
			"$code, $(grep 'topology does' "$box/results/not-compared.txt")"
	fi
done
scenario "a benchmark that only head has" parts benchmark="$one_more; echo BenchmarkDecode 1 5 ns/op"
if chosen; then
	shows "a benchmark of one version is named" 'record Bench' "- internal/infrastructure/natsjs/record BenchmarkDecodeNew is in one version only"
fi
scenario "parts with their defaults" parts LOAD_PART_ROUNDS=
if chosen; then
	said "the default rounds of a part" 20 "$(wc -l <"$box/results/parts-head.txt" | tr -d ' ')"
fi
scenario "no benchmark in common" parts benchmark='exit 0'
if chosen; then
	shows "nothing in common is named" 'natsjs/record|one version' "- internal/infrastructure/natsjs/record has no benchmark ^BenchmarkDecode in both versions~- no comparison: one version has no measurements"
fi

if chosen "wrong calls of the scripts"; then
	said "an unknown scenario" "usage: hack/load-scenario.sh forms|loss|parts|steps <new output directory>" "$(hack/load-scenario.sh all "$cases/none" 2>&1 || true)"
	said "a results folder that exists" "File exists" "$(hack/load-scenario.sh loss "$cases" 2>&1 | grep -o 'File exists' || true)"
	said "a job that ended before it began" "the job ended before it began" "$(hack/load-summary.sh "$cases/none" | grep 'before it began')"
fi
finish
