#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 1 ]; then
	echo "usage: hack/rerun-flaky.sh <run-id> (env: GH_TOKEN, GH_REPO)" >&2
	exit 2
fi
run_id=$1
repo=${GH_REPO:?rerun-flaky: GH_REPO is not set}
network_pattern="Couldn't connect to server|Failed to connect to github.com port 443|Could not resolve host: github.com|Failed to CreateArtifact: Unable to make request: ETIMEDOUT"
failed_jobs=$(gh api "repos/$repo/actions/runs/$run_id/jobs?filter=latest&per_page=100" \
	--jq '.jobs[] | select(.conclusion == "failure") | .id')
if [ -z "$failed_jobs" ]; then
	echo "rerun-flaky: run $run_id has no failed jobs, nothing to rerun"
	exit 0
fi
for job_id in $failed_jobs; do
	log=$(gh api "repos/$repo/actions/jobs/$job_id/logs" --allow-escape-sequences)
	if ! grep -Eq "$network_pattern" <<<"$log"; then
		echo "rerun-flaky: job $job_id failed for another reason, run $run_id is not rerun"
		exit 0
	fi
done
echo "rerun-flaky: every failed job of run $run_id lost the network, rerunning once"
gh run rerun "$run_id" --failed --repo "$repo"
