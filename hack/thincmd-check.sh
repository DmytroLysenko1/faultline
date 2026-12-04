#!/usr/bin/env bash
set -euo pipefail

THINCMD_INTERIM="${THINCMD_INTERIM-^cmd/faultline/(partition|partitionstop|partitionstats|partitionopts|exitcode|stats_groups)\.go$}"
THINCMD_INTERIM_LINES="${THINCMD_INTERIM_LINES-^cmd/faultline/processor\.go:[0-9]+:[[:space:]]*(ResponseBudget: responseBudget,|observed\.Thresholds = processing\.Thresholds\(&cfg\.Limits, cfg\.IdleAfter\)|Bytes: (cfg\.FeedMaxBytes \+ feedPullMaxBytes \+ natsjs\.MaxMessageBytes|cfg\.Limits\.WorstCaseHeapBytes\(\)|\(memgraph\.HeldSnapshots \+ processing\.HeldSnapshots\) \* view|topology\.ApplyHeapBytes\(otlp\.MaxSpansPerRequest\)|checkpoint\.WorstHeapBytes\(\) \+ cfg\.Limits\.CheckpointIndexBytes\(\)),)$}"

units=(
	internal/infrastructure/natsjs/natsunit
	internal/infrastructure/natsjs/streamwait
	internal/infrastructure/natsjs/tokens/tokensunit
	internal/infrastructure/natsjs/tokens/tokensrun
	internal/infrastructure/natsjs/provision
	internal/infrastructure/partition
	internal/application/processing
	internal/interfaces/otlp/otlpunit
	internal/interfaces/connectapi/apiunit
	internal/interfaces/httpstop
	internal/infrastructure/selftrace/selftraceunit
)

spawn_allow="$(dirname "$0")/thincmd-spawn.allow"

duration_unit='time\.(Nanosecond|Microsecond|Millisecond|Second|Minute|Hour)'
sized_name='[A-Za-z0-9_]*(Budget|Bytes|Grace|Timeout|TTL)'
operand="(${sized_name}|${duration_unit})"
declared_default='^[0-9]+:[[:space:]]*(const[[:space:]]+)?(default|min|max)[A-Z][A-Za-z0-9_]*[[:space:]]'

statement_patterns=(
	'^[[:space:]]*go '
	'\.Go\('
	'select \{'
	'^[[:space:]]*for \{'
	'for range '
	'time\.AfterFunc\('
	'context\.AfterFunc\('
	'net\.ListenConfig'
	'http\.Server\{'
)

status=0

report() {
	local hits="$2"
	if [ -n "$THINCMD_INTERIM_LINES" ]; then hits="$(printf '%s\n' "$hits" | grep -Ev "$THINCMD_INTERIM_LINES" || true)"; fi
	[ -n "$hits" ] || return 0
	printf 'thincmd-check: %s: %s\n' "$1" "$hits" >&2
	status=1
}

cmd_files() {
	git ls-files -co --exclude-standard -- 'cmd/faultline/*.go' |
		grep -v '_test\.go$' |
		if [ -n "$THINCMD_INTERIM" ]; then grep -Ev "$THINCMD_INTERIM" || true; else cat; fi
}

scan() {
	local rule="$1" pattern="$2" file="$3"
	local hits
	hits="$(grep -nE -- "$pattern" "$file" || true)"
	[ -z "$hits" ] || report "$rule" "$(printf '%s\n' "$hits" | sed "s#^#${file}:#")"
}

scan_loops() {
	local file="$1" hits
	hits="$(grep -nE '^[[:space:]]*for ' "$file" | grep -vE '(^|[^[:alnum:]_])range([^[:alnum:]_]|$)' || true)"
	[ -z "$hits" ] || report "a loop that is not a range" "$(printf '%s\n' "$hits" | sed "s#^#${file}:#")"
}

scan_durations() {
	local file="$1" hits
	hits="$(grep -nE "^[[:space:]]*(const[[:space:]]+)?[A-Za-z0-9_]+[[:space:]]+([A-Za-z.]+[[:space:]]+)?=[^=].*${duration_unit}" "$file" |
		grep -vE "$declared_default" || true)"
	[ -z "$hits" ] || report "a duration constant that is not default, min or max" "$(printf '%s\n' "$hits" | sed "s#^#${file}:#")"
}

scan_arithmetic() {
	local file="$1" hits
	hits="$(grep -nE "(${operand}\)?[[:space:]]*[-+*/][[:space:]]*[A-Za-z0-9_(])|([A-Za-z0-9_)][[:space:]]*[-+*/][[:space:]]*\(?${operand}\b)" "$file" |
		grep -vE "$declared_default" || true)"
	[ -z "$hits" ] || report "arithmetic on a budget, size or duration" "$(printf '%s\n' "$hits" | sed "s#^#${file}:#")"
}

while IFS= read -r file; do
	for pattern in "${statement_patterns[@]}"; do
		scan "cmd holds a statement the packages own" "$pattern" "$file"
	done
	scan_loops "$file"
	scan_durations "$file"
	scan_arithmetic "$file"
done < <(cmd_files)

spawns_in() {
	awk '
		/^func / { name = $0; sub(/^func (\([^)]*\) )?/, "", name); sub(/[(\[].*$/, "", name) }
		/^[[:space:]]*go / || /\.Go\(/ { printf "%s:%d %s\n", FILENAME, FNR, name }
	' "$@"
}

for dir in "${units[@]}"; do
	[ -d "$dir" ] || continue
	files=()
	while IFS= read -r file; do
		files+=("$file")
	done < <(git ls-files -co --exclude-standard -- "$dir/*.go" | grep -v '_test\.go$')
	[ "${#files[@]}" -gt 0 ] || continue
	while IFS= read -r spawn; do
		location="${spawn%% *}"
		owner="${location%%:*} ${spawn#* }"
		grep -qxF "$owner" "$spawn_allow" || report "a goroutine outside the supervisor" "$spawn"
	done < <(spawns_in "${files[@]}")
done

exit "$status"
