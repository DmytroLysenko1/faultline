#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=hack/load-probes-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/load-probes-lib.sh" "$@"

# shellcheck disable=SC2016
lists='[[ "$1" != -test.list ]] || { echo BenchmarkDecode && exit; }'
sha=0123456789012345678901234567890123456789

# shellcheck disable=SC2317,SC2329
stand_in_for_the_tools() {
	lscpu() {
		case "${1:-}" in
		"") printf 'Model name: test\nCPU(s): 4\n' ;;
		*) printf '0,0\n1,1\n2,0\n3,1\n' ;;
		esac
	}
	git() {
		case "$1 $2" in
		"rev-parse --verify") echo "$sha" ;;
		"worktree add")
			mkdir -p "$5/internal/infrastructure/natsjs/record" "$5/internal/domain/topology"
			[[ "$5" == */base ]] || mkdir -p "$5/pkg/sketch"
			;;
		esac
	}
	go() {
		case "$1 $2" in
		"build -trimpath") echo "${PWD##*/}" >>"$box/built" ;;
		"test -c") printf '#!/usr/bin/env bash\n%s\n' "$benchmark" >"$4" && chmod +x "$4" ;;
		"tool benchstat") echo "a table" && return "$benchstat_code" ;;
		esac
	}
	timeout() {
		local out="${*: -1}" name="${*: -1}"
		name="${name##*/}"
		echo "${*:2}" >>"$box/started"
		mkdir "$out"
		[[ "$name" != "$cut" ]] || return 124
		[[ "$name" != "$killed" ]] || kill_the_job
		[[ "$name" != "$fails" ]] || return 3
		jq "$result" "$report" >"$out/result.json"
		jq -e .passed "$out/result.json" >/dev/null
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
		cut="" killed="" fails="" result=. benchstat_code=0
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

shows() {
	said "$1" "$3" "$(grep -E "$2" <<<"$summary" | paste -sd '~' - || true)"
}

row="| 10 | 2 | 7 | 50 | 5 | 1.3 | 2.3 | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | nothing, the asked rate was reached |"

scenario "a right loss" loss
if chosen; then
	said "a right scenario passes" 0 "$code"
	shows "each run has a row" '^\| loss-(replicated|refusals)' "| loss-replicated-1 | yes $row~| loss-refusals-1 | yes $row"
	shows "a finished scenario has no warning" 'stopped before' ""
	said "loss builds only the head" head "$(cat "$box/built")"
	said "each run has a time limit and its settings" \
		"600 env LOAD_PROGRAM=./trees/bin/head LOAD_ROLES=all LOAD_WORKERS=4 LOAD_RATE=1000 LOAD_DURATION=60 LOAD_EXPECT=overload hack/load-run.sh ./results/loss-overload-1" \
		"$(grep overload "$box/started" | sed -E "s|=[^ ]*/load-trees\.[^/]*|=./trees|; s|$box|.|")"
fi
scenario "one run is cut" loss cut=loss-one-nats-1
if chosen; then
	said "a cut run fails the scenario" 1 "$code"
	shows "a cut run is named and the next ones are there" '^\| loss-(one|over)' "| loss-one-nats-1 | NO: cut, the run took too long |~| loss-overload-1 | yes $row"
fi
scenario "one run ends without a result" loss fails=loss-one-nats-1
if chosen; then
	shows "a failed run is named with its code" '^\| loss-one' "| loss-one-nats-1 | NO: no result, exit code 3, see the log of the job |"
fi
scenario "the job is stopped" loss killed=loss-overload-1
if chosen; then
	shows "the run it was stopped in and the missing rest are named" '^\| loss-over|stopped before' \
		"| loss-overload-1 | NO: the job was stopped in this run |~**The job was stopped before its end: what would come next is missing here.**"
fi
scenario "a wrong run" loss result='.passed = false | .failed = "edges=wrong" | .p99_ms = null | .limiting = ["disk", "NATS CPU"] | .outside = [range(60) | {edge: "a -> \(.)", shown: 1, least: 2, most: 3}]'
if chosen; then
	said "a wrong run fails the scenario" 1 "$code"
	shows "a wrong run says why" '^\| loss-one' "| loss-one-nats-1 | NO: edges=wrong ${row/2.3 | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | nothing, the asked rate was reached/not measured | 1 | 50 | 0.1 | 0.2 | 0.5 | 1 | 3 | 6 | disk, NATS CPU}"
	shows "the first hundred wrong edges are shown" '^- .*: a -> 39 shows' "- loss-replicated-1: a -> 39 shows 1 calls, allowed 2 to 3~- loss-one-nats-1: a -> 39 shows 1 calls, allowed 2 to 3"
	said "how many edges are listed" 100 "$(grep -c '^- .*shows' <<<"$summary")"
	shows "the edges left out are counted" '^- and' "- and 140 more, see result.json of the runs"
fi

scenario "forms" forms
if chosen; then
	said "forms build both versions" "base head" "$(paste -sd ' ' - <"$box/built")"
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
scenario "benchstat fails" forms benchstat_code=1
if chosen; then
	said "a failed benchstat fails the scenario" 1 "$code"
	shows "a failed benchstat is named and the runs are there" '^- bench|base-1' "| http-gzip-true-clients-1-base-1 | yes $row~- benchstat failed, its error is in the log of the job"
fi

scenario "steps" steps
if chosen; then
	said "both layouts take the step" "steps-all-100-1 steps-apart-100-1" "$(paste -sd ' ' - <"$box/results/runs.txt")"
fi

scenario "parts" parts
if chosen; then
	said "a package that base does not have is no failure" 0 "$code"
	shows "a package that base does not have is named" 'pkg/sketch' "- pkg/sketch is not in base"
	said "both versions of a benchmark are measured in turns" "BenchmarkDecode 1 5 ns/op 4, BenchmarkDecode 1 5 ns/op 4" "$(for version in base head; do uniq -c "$box/results/parts-$version.txt" | sed -E 's/^ *([0-9]+) (.*)/\2 \1/'; done | paste -sd ',' - | sed 's/,/, /')"
fi
scenario "a benchmark that fails" parts benchmark="$lists; exit 1"
if chosen; then
	said "a failed benchmark fails the scenario" 1 "$code"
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
