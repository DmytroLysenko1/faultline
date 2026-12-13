#!/usr/bin/env bash

# shellcheck disable=SC2034
every_package=./...
test_suffix=_test.go

guard_archive() {
	local repo=$1 revision=$2 destination=$3
	git -C "$repo" archive "$revision" | tar -x -C "$destination"
}

drop_test_files() {
	grep -v -- "${test_suffix//./\\.}\$" || true
}

change_base() {
	local wanted=$1 tool=$2
	if git rev-parse --verify --quiet "${wanted}^{commit}" >/dev/null; then
		printf '%s\n' "$wanted"
		return
	fi
	if [ "${CI:-}" = true ]; then
		echo "$tool: base '$wanted' is not a commit; CI names its base, no HEAD~1 fallback" >&2
		return 2
	fi
	if ! git rev-parse --verify --quiet "HEAD~1^{commit}" >/dev/null; then
		echo "$tool: base '$wanted' is not a commit and HEAD has no parent" >&2
		return 2
	fi
	echo "$tool: base '$wanted' is not a commit, checking against HEAD~1" >&2
	printf '%s\n' HEAD~1
}

guard_diff() {
	git diff --no-renames "$@"
}

tree_header() {
	printf '# tree %s\n' "$({
		git rev-parse HEAD
		guard_diff "$1"
		git ls-files -o --exclude-standard -z | xargs -0 shasum -a 256 --
	} | shasum -a 256 | cut -d' ' -f1)"
}

drop_testdata() {
	grep -vE '(^|/)testdata(/|$)' || true
}

go_files() {
	grep -E '\.go$' | drop_testdata || true
}

changed_go_files() {
	{
		guard_diff --name-only --diff-filter=d "$1"
		git ls-files -o --exclude-standard
	} | go_files
}

deleted_go_files() {
	guard_diff --name-only --diff-filter=D "$1" | go_files
}

owner_packages() {
	{
		changed_go_files "$1"
		deleted_go_files "$1"
	} | run_tool placement -owners /dev/stdin .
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
