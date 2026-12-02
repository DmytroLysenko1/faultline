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
files=(ca.crt ca.key tls.crt tls.key)

complete() {
	local file
	for file in "${files[@]}"; do
		[[ -s "$out/$file" ]] || return 1
	done
	openssl verify -CAfile "$out/ca.crt" "$out/tls.crt" >/dev/null 2>&1 || return 1
	openssl x509 -checkend "$renew_before_seconds" -noout -in "$out/tls.crt" >/dev/null || return 1
}

if [[ "$force" != --force ]] && complete; then
	echo "devca: reusing the dev CA and the server certificate in $out" >&2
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

	openssl ecparam -name prime256v1 -genkey -noout -out "$work/tls.key"
	openssl req -new -key "$work/tls.key" -subj "/CN=faultline.faultline.svc" -out "$work/tls.csr"
	printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=%s\n' \
		"$server_names" >"$work/server.ext"
	openssl x509 -req -in "$work/tls.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
		-sha256 -days "$validity_days" -extfile "$work/server.ext" -out "$work/tls.crt" 2>/dev/null

	for file in "${files[@]}"; do
		chmod 600 "$work/$file"
		mv -f "$work/$file" "$out/$file"
	done
)
echo "devca: generated the dev CA and the server certificate in $out" >&2
