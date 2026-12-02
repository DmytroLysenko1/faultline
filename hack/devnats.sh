#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"
# shellcheck source=hack/lib.sh
source hack/lib.sh
script=devnats

port="${DEV_NATS_PORT:-4222}"
url="nats://127.0.0.1:${port}"
work="$repo_root/tmp/dev"
accounts="$work/accounts"
store="$work/jetstream"
spool="$work/spool"
conf="$work/nats.conf"
pid_file="$work/nats.pid"
server_log="$work/nats.log"
bin="$repo_root/tmp/bin"
nats_server="$bin/nats-server"
faultline="$bin/faultline"
ready_line="Server is ready"
ready_polls=50
ready_poll_seconds=0.2

stop_previous() {
	local pid
	if [[ ! -f "$pid_file" ]]; then
		return
	fi
	pid="$(cat "$pid_file")"
	if [[ "$(ps -p "$pid" -o comm= 2>/dev/null)" == *nats-server ]] && kill "$pid" 2>/dev/null; then
		log "stopping the previous dev nats-server (pid $pid)"
		while kill -0 "$pid" 2>/dev/null; do
			sleep "$ready_poll_seconds"
		done
	fi
	rm -f "$pid_file"
}

port_free() {
	! (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null
}

build() {
	log "building nats-server (the go.mod version) and faultline into $bin"
	mkdir -p "$bin"
	go build -o "$nats_server" github.com/nats-io/nats-server/v2
	go build -o "$faultline" ./cmd/faultline
}

generate_accounts() {
	log "generating the NATS accounts and creds into $accounts"
	rm -rf "$work"
	mkdir -p "$work" "$spool"
	chmod 700 "$work"
	go run ./hack/natsaccounts -out "$accounts" >"$work/accounts.env"
}

write_role_envs() {
	awk -v dir="$work" -v url="$url" -v spool="$spool" '
		/^# / {
			role = $2
			file = dir "/" role ".env"
			printf "NATS_URL=%s\nINSTANCE=dev-%s\nCHECKPOINT_DIR=%s\n", url, role, spool >file
			next
		}
		{ print >file }
	' "$work/accounts.env"
}

write_conf() {
	cat >"$conf" <<CONF
listen: 127.0.0.1:${port}
max_payload: 8MB
jetstream {
  store_dir: "${store}"
  max_memory_store: 64MB
  max_file_store: 5GB
}

include accounts/nats-accounts.conf
CONF
}

start_server() {
	log "starting nats-server on $url (log in $server_log)"
	nohup "$nats_server" --config "$conf" >"$server_log" 2>&1 &
	echo $! >"$pid_file"
	for _ in $(seq "$ready_polls"); do
		if grep -qF "$ready_line" "$server_log"; then
			return
		fi
		sleep "$ready_poll_seconds"
	done
	cat "$server_log" >&2
	fail "nats-server is not ready on $url"
}

as_role() {
	local role="$1"
	shift
	(
		set -a
		# shellcheck source=/dev/null
		source "$work/$role.env"
		set +a
		"$faultline" "$@"
	)
}

print_envs() {
	local file
	for file in "$work"/*.env; do
		[[ "$file" == "$work/accounts.env" ]] && continue
		printf '\n%s\n' "$file"
		cat "$file"
	done
	printf '\nstop the server with: kill %s\n' "$(cat "$pid_file")"
}

main() {
	stop_previous
	port_free || fail "local port $port is busy: set DEV_NATS_PORT to a free port"
	build
	generate_accounts
	write_role_envs
	write_conf
	start_server
	log "provisioning the streams and buckets under the provisioner creds"
	as_role provisioner provision
	log "creating the token bucket under the tokens creds"
	as_role tokens tokens init
	print_envs
}

main "$@"
