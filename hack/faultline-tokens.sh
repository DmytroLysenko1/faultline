#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
# shellcheck source=hack/lib.sh
source hack/lib.sh

namespace=faultline
image=faultline:dev
creds_secret=faultline-tokens-creds
creds_file=/creds/tokens.creds
secret_mode=256
ca_secret=nats-ca
ca_file=/nats-ca/ca.crt
container=tokens
pod="faultline-tokens-$$"
pod_deadline_seconds=300
ready_wait=60s

pod_manifest() {
	cat <<JSON
{
  "apiVersion": "v1",
  "kind": "Pod",
  "metadata": {"name": "$pod"},
  "spec": {
    "restartPolicy": "Never",
    "activeDeadlineSeconds": $pod_deadline_seconds,
    "automountServiceAccountToken": false,
    "securityContext": {
      "runAsNonRoot": true,
      "runAsUser": 65532,
      "runAsGroup": 65532,
      "fsGroup": 65532,
      "seccompProfile": {"type": "RuntimeDefault"}
    },
    "containers": [{
      "name": "$container",
      "image": "$image",
      "imagePullPolicy": "Never",
      "command": ["/faultline", "idle"],
      "env": [
        {"name": "NATS_URL", "value": "tls://nats:4222"},
        {"name": "NATS_TLS_CA_FILE", "value": "$ca_file"},
        {"name": "NATS_CREDS_FILE", "value": "$creds_file"}
      ],
      "securityContext": {
        "allowPrivilegeEscalation": false,
        "readOnlyRootFilesystem": true,
        "capabilities": {"drop": ["ALL"]}
      },
      "volumeMounts": [
        {"name": "creds", "mountPath": "/creds", "readOnly": true},
        {"name": "nats-ca", "mountPath": "/nats-ca", "readOnly": true}
      ]
    }],
    "volumes": [
      {"name": "creds", "secret": {"secretName": "$creds_secret", "defaultMode": $secret_mode}},
      {"name": "nats-ca", "secret": {"secretName": "$ca_secret", "defaultMode": $secret_mode}}
    ]
  }
}
JSON
}

in_namespace() {
	kubectl --context "$context" -n "$namespace" "$@"
}

trap 'in_namespace delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true' EXIT

main() {
	local code=0
	pod_manifest | in_namespace create -f - >/dev/null
	in_namespace wait --for=condition=Ready "pod/$pod" --timeout="$ready_wait" >/dev/null ||
		fail "the tokens pod $pod is not ready in $ready_wait"
	in_namespace exec "$pod" -c "$container" -- /faultline tokens "$@" || code=$?
	exit "$code"
}

main "$@"
