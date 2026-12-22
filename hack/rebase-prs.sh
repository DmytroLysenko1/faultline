#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 0 ]; then
	echo "usage: hack/rebase-prs.sh (env: GITHUB_REPOSITORY, PR_REBASE_TOKEN; optional BASE_BRANCH, default dev)" >&2
	exit 2
fi
repo=${GITHUB_REPOSITORY:?rebase-prs: GITHUB_REPOSITORY is not set}
base=${BASE_BRANCH:-dev}
label=needs-rebase
dependabot=app/dependabot
dependabot_command='@dependabot rebase'
if [ -z "${PR_REBASE_TOKEN:-}" ]; then
	echo "::notice::rebase-prs: secret PR_REBASE_TOKEN is not set, pull requests are not rebased"
	exit 0
fi
GH_TOKEN=$PR_REBASE_TOKEN
export GH_TOKEN
export GIT_TERMINAL_PROMPT=0
encoded=$(printf 'x-access-token:%s' "$PR_REBASE_TOKEN" | base64 | tr -d '\n')
if [ -n "${GITHUB_ACTIONS:-}" ]; then
	echo "::add-mask::$encoded"
fi
git_push() {
	git -c "http.https://github.com/.extraheader=AUTHORIZATION: basic $encoded" \
		-c core.hooksPath=/dev/null push "$@"
}
git_rebase() {
	git -c user.name=rebase-bot -c user.email=rebase-bot@users.noreply.github.com \
		-c core.hooksPath=/dev/null rebase "$@"
}
label_exists=false
add_label() {
	if [ "$label_exists" = false ]; then
		gh label create "$label" --repo "$repo" --force \
			--color D93F0B --description "The branch conflicts with $base; rebase it by hand" >/dev/null
		label_exists=true
	fi
	gh pr edit "$1" --repo "$repo" --add-label "$label" >/dev/null
}
drop_label() {
	if [ "$2" = true ]; then
		gh pr edit "$1" --repo "$repo" --remove-label "$label" >/dev/null
	fi
}
request_dependabot() {
	local number=$1 sha=$2 behind last pushed
	behind=$(gh api "repos/$repo/compare/$base...$sha" --jq .behind_by)
	if [ "$behind" = 0 ]; then
		echo "#$number: dependabot branch is on $base"
		return 0
	fi
	pushed=$(gh api "repos/$repo/commits/$base" --jq .commit.committer.date)
	last=$(gh api "repos/$repo/issues/$number/comments" --paginate \
		--jq "[.[] | select(.body == \"$dependabot_command\")] | last | .created_at // \"\"")
	if [ -n "$last" ] && [[ "$last" > "$pushed" ]]; then
		echo "#$number: dependabot was already asked after the $base push"
		return 0
	fi
	gh pr comment "$number" --repo "$repo" --body "$dependabot_command" >/dev/null
	echo "#$number: asked dependabot to rebase"
}
rebase_branch() {
	local number=$1 ref=$2 labelled=$3 sha
	git fetch -q --no-tags origin "+refs/heads/$ref:refs/remotes/origin/$ref" || return 1
	sha=$(git rev-parse --verify "refs/remotes/origin/$ref^{commit}") || return 1
	if git merge-base --is-ancestor "origin/$base" "$sha"; then
		echo "#$number: already contains $base"
		drop_label "$number" "$labelled"
		return 0
	fi
	git checkout -q --detach "$sha" || return 1
	if ! git_rebase "origin/$base" >/dev/null 2>&1; then
		git rebase --abort
		add_label "$number"
		echo "#$number: conflicts with $base, labelled $label"
		return 0
	fi
	if [ "$(git rev-parse HEAD)" = "$(git rev-parse "origin/$base")" ]; then
		echo "#$number: $ref has no commits of its own left on $base, not pushed"
		drop_label "$number" "$labelled"
		return 0
	fi
	if git_push -q --force-with-lease="refs/heads/$ref:$sha" origin "HEAD:refs/heads/$ref"; then
		drop_label "$number" "$labelled"
		echo "#$number: rebased onto $base"
		return 0
	fi
	echo "#$number: push of $ref was rejected, the branch moved" >&2
}
git fetch -q --no-tags origin "+refs/heads/$base:refs/remotes/origin/$base"
listing=$(gh pr list --repo "$repo" --base "$base" --state open --limit 200 \
	--json number,headRefName,headRefOid,isCrossRepository,author,labels \
	--jq ".[] | select(.isCrossRepository | not) | [.number, .headRefName, .headRefOid, .author.login, ([.labels[].name] | index(\"$label\") != null)] | @tsv")
while IFS=$'\t' read -r number ref sha author labelled; do
	if [ -z "$number" ]; then
		continue
	fi
	if [ "$author" = "$dependabot" ]; then
		request_dependabot "$number" "$sha"
		continue
	fi
	rebase_branch "$number" "$ref" "$labelled" || echo "#$number: rebase failed" >&2
done <<<"$listing"
