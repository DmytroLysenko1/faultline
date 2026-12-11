#!/usr/bin/env bash
# shellcheck disable=SC2034
placement_map=hack/placement.map

change_base() {
	local wanted=$1 tool=$2
	if git rev-parse --verify --quiet "${wanted}^{commit}" >/dev/null; then
		printf '%s\n' "$wanted"
		return
	fi
	if ! git rev-parse --verify --quiet "HEAD~1^{commit}" >/dev/null; then
		echo "$tool: base '$wanted' is not a commit and HEAD has no parent" >&2
		return 2
	fi
	echo "$tool: base '$wanted' is not a commit, checking against HEAD~1" >&2
	printf '%s\n' HEAD~1
}

tree_header() {
	printf '# tree %s\n' "$({
		git rev-parse HEAD
		git diff "$1"
		git ls-files -o --exclude-standard -z | xargs -0 shasum -a 256 --
	} | shasum -a 256 | cut -d' ' -f1)"
}

go_files() {
	grep -E '\.go$' | grep -vE '(^|/)testdata/' || true
}

changed_go_files() {
	{
		git diff --name-only --diff-filter=d "$1"
		git ls-files -o --exclude-standard
	} | go_files
}

owner_packages() {
	changed_go_files "$1" | run_tool placement -map "$placement_map" -owners /dev/stdin .
}

slice_dir() {
	printf '%s/%s\n' "${WORK_ROOT:-work}" "$1"
}

run_tool() {
	local name=$1
	shift
	if [ -n "${GUARD_BIN:-}" ]; then
		"$GUARD_BIN/$name" "$@"
		return
	fi
	case $name in
	*.sh) bash "hack/$name" "$@" ;;
	*) go run "./hack/$name" "$@" ;;
	esac
}

allow_file() {
	local path
	path=hack/$(run_tool "$1" -allow-name)
	[ ! -f "$path" ] || printf '%s\n' "$path"
}
