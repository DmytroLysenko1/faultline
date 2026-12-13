#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=hack/guard-lib.sh
source "$here/guard-lib.sh"

units=(
	internal/infrastructure/natsjs/natsunit
	internal/infrastructure/natsjs/streamwait
	internal/infrastructure/natsjs/tokens/tokensunit
	internal/infrastructure/natsjs/tokens/tokensrun
	internal/interfaces/tokenscli
	internal/infrastructure/natsjs/provision
	internal/infrastructure/partition
	internal/application/processing
	internal/interfaces/otlp/otlpunit
	internal/interfaces/connectapi/apiunit
	internal/interfaces/httpstop
	internal/infrastructure/selftrace/selftraceunit
)

duration_unit='time\.(Nanosecond|Microsecond|Millisecond|Second|Minute|Hour)'
sized_name='[A-Za-z0-9_]*(Budget|Bytes|Grace|Timeout|TTL)'
operand="(${sized_name}|${duration_unit})"
declared_default='^[0-9]+:[[:space:]]*(const[[:space:]]+)?(default|min|max)[A-Z][A-Za-z0-9_]*[[:space:]]'

status=0

report() {
	local hits="$2"
	[ -n "$hits" ] || return 0
	printf 'thincmd-check: %s: %s\n' "$1" "$hits" >&2
	status=1
}

cmd_files() {
	git ls-files -co --exclude-standard -- 'cmd/faultline/*.go' | drop_test_files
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
	done < <(git ls-files -co --exclude-standard -- "$dir/*.go" | drop_test_files)
	[ "${#files[@]}" -gt 0 ] || continue
	while IFS= read -r spawn; do
		report "a goroutine outside the supervisor" "$spawn"
	done < <(spawns_in "${files[@]}")
done

exit "$status"
