#!/usr/bin/env bash
set -euo pipefail

usage="usage: hack/devca.sh <out-dir> [--force]"
out="${1:-}"
force="${2:-}"
[[ -n "$out" && ( -z "$force" || "$force" == --force ) ]] || {
	echo "$usage" >&2
	exit 2
}

validity_days=825
renew_before_seconds=86400
server_names="DNS:faultline.faultline.svc,DNS:faultline,DNS:localhost,IP:127.0.0.1"
nats_names="DNS:nats,DNS:nats.faultline.svc,DNS:localhost,IP:127.0.0.1"
files=(ca.crt ca.key tls.crt tls.key nats.crt nats.key)
certs=(tls.crt nats.crt)

complete() {
	local file cert
	for file in "${files[@]}"; do
		[[ -s "$out/$file" ]] || return 1
	done
	for cert in "${certs[@]}"; do
		openssl verify -CAfile "$out/ca.crt" "$out/$cert" >/dev/null 2>&1 || return 1
		openssl x509 -checkend "$renew_before_seconds" -noout -in "$out/$cert" >/dev/null || return 1
	done
}

issue_server() {
	local work="$1" name="$2" common_name="$3" names="$4"
	openssl ecparam -name prime256v1 -genkey -noout -out "$work/$name.key"
	openssl req -new -key "$work/$name.key" -subj "/CN=$common_name" -out "$work/$name.csr"
	printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=%s\n' \
		"$names" >"$work/$name.ext"
	openssl x509 -req -in "$work/$name.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
		-sha256 -days "$validity_days" -extfile "$work/$name.ext" -out "$work/$name.crt" 2>/dev/null
}

if [[ "$force" != --force ]] && complete; then
	echo "devca: reusing the dev CA and the server certificates in $out" >&2
	exit 0
fi

(
	umask 077
	mkdir -p "$out"
	chmod 700 "$out"
	work="$(mktemp -d "$out/.devca.XXXXXX")"
	trap 'rm -rf "$work"' EXIT

	openssl ecparam -name prime256v1 -genkey -noout -out "$work/ca.key"
	openssl req -x509 -new -key "$work/ca.key" -sha256 -days "$validity_days" \
		-subj "/CN=faultline dev CA" -out "$work/ca.crt" \
		-addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
		-addext "keyUsage=critical,keyCertSign,cRLSign"

	issue_server "$work" tls faultline.faultline.svc "$server_names"
	issue_server "$work" nats nats.faultline.svc "$nats_names"

	for file in "${files[@]}"; do
		chmod 600 "$work/$file"
		mv -f "$work/$file" "$out/$file"
	done
)
echo "devca: generated the dev CA and the server certificates in $out" >&2
