# Step 1 demo: OTel Demo → faultline → service graph

`make demo-1` runs the OpenTelemetry Demo in a local kind cluster, sends its traces to faultline and checks the graph faultline builds against the reference edges in `test/demo/otel-demo/`.

## Before you start

- Docker with at least **8 GB** of VM memory (Docker Desktop: Settings → Resources; OTel Demo alone needs about 7 GiB, faultline adds up to 2 GiB and NATS up to 512 MiB).
- `kind`, `kubectl`, `helm` and `go`. The pinned versions are in `hack/versions.env`; `hack/check-versions.sh` warns about differences but does not stop the demo.
- Local port 18080 free, or set `DEMO_PORT` to another port.

## Run

```sh
make demo-1
```

The script works in the kind cluster `faultline-demo` and always passes `--context kind-faultline-demo`, so your current kubectl context is never touched. It is safe to run again on top of a running demo: the cluster is reused, faultline is rebuilt and restarted, OTel Demo is upgraded in place.

Steps, each logged as `demo-1: …`:

1. Build `tmp/bin/faultctl` and `tmp/bin/democheck`.
2. Create or reuse the single-node cluster from `deploy/kind/kind-config-demo.yaml`. A cluster built from another node image is recreated.
3. Build `faultline:dev`, load it into kind (the node pulls `NATS_IMAGE` from `versions.env` by digest itself: `kind load` of a multi-platform image fails with the containerd image store), generate the NATS accounts and creds once into `tmp/demo/accounts` (`go run ./hack/natsaccounts -out tmp/demo/accounts`; a later run reuses them) and the dev CA with the OTLP server certificate into `tmp/demo/otlp-tls` (`hack/devca.sh tmp/demo/otlp-tls`, SAN `faultline.faultline.svc`, `faultline`, `localhost`, `127.0.0.1`; a later run reuses them while they verify against the CA and stay valid for another day, even if the SAN list in the script has changed since; `--force` issues new ones, so run `hack/devca.sh tmp/demo/otlp-tls --force` after changing the SAN list), store them as the Secrets `nats-accounts`, `faultline-creds`, `faultline-provisioner-creds`, `faultline-tokens-creds`, `faultline-otlp-tls` (`tls.crt`, `tls.key`, mounted into the faultline pod) and `faultline-otlp-ca` (`ca.crt` in the namespace `otel-demo`, the collector's `tls.ca_file`), apply `deploy/dev/skeleton`, restart NATS when the accounts were just generated (a running NATS does not reload the Secret `nats-accounts`), wait until NATS is ready, run the Job `faultline-provision` (`deploy/dev/provision-job.yaml`, the `provisioner` creds) and wait until it completes or fails (`backoffLimit: 0`; its log is printed on failure), then restart faultline, run `faultline tokens init` through `hack/faultline-tokens.sh` (a short-lived pod with the `tokens` creds, retried until NATS answers; an error of the command itself, `faultline tokens: …`, stops the demo at once) and wait until `/readyz` answers 200 (up to 3 minutes: the pod waits for the token bucket, takes the partition lease and restores the checkpoint; the streams are already there).
4. Issue an ingest token of the tenant `default` into the Secret `otel-demo/ingest-token` (key `token`, the token id in the annotation `ingest-token-id`) and wait until 30 s have passed since the issue, so that faultline accepts it.
5. Install OTel Demo (chart version from `versions.env`) with `deploy/dev/otel-demo-values.yaml` and `deploy/dev/otel-demo-faultline-values.yaml`, restart the collector DaemonSet (it reads `INGEST_TOKEN` from the Secret only at start), wait until every Deployment and the collector are ready, then revoke every other token of the tenant `default`, keeping the one whose id is in the Secret (a run that stopped half way leaves its token to this cleanup). The first run pulls about 25 images and takes 10–15 minutes.
6. Port-forward the faultline API to `127.0.0.1:$DEMO_PORT`, wait for `/readyz`, poll the graph every 10 s for up to 5 minutes until every required edge is there.
7. Wait for a `pipeline.stats` log record, then run the full check.

A passing run ends with:

```
15/15 required, 0 optional, 15 edges, I1 ok, I3 skipped
demo-1: demo passed; graph in tmp/demo/graph.json
```

The optional count changes from run to run. I3 (the sum of edge calls equals `matched − graph_overflow`) is checked only when the last whole `pipeline.stats` record has the same revision as the exported graph; under live traffic the graph usually moves on between the two, so `skipped` is normal.

Expect a large share of `expired` halves in `pipeline.stats`: the load generator calls `frontend-proxy` without client spans, and Envoy's client spans to some upstreams get no server span back. These are visible as `unanswered_calls` on the caller node and never become edges.

## Look at the graph

```sh
kubectl --context kind-faultline-demo -n faultline port-forward svc/faultline 18080:8080 &
tmp/bin/faultctl graph export -o dot --server http://127.0.0.1:18080 | dot -Tsvg > graph.svg
tmp/bin/faultctl graph export -o json --server http://127.0.0.1:18080 | jq '.edges | length'
```

`faultctl` waits 10 s by default; over a slow port-forward use `--timeout 1m`.

The graph is published once per `EARLY_FIRE_PERIOD` (1 s by default), so a new service or edge shows up to one second after the processor has found it, later with a longer period.

With `grpcurl` (reflection is on), large graphs need a bigger message limit than the default 4 MiB:

```sh
grpcurl -plaintext -max-msg-sz 201326592 127.0.0.1:18080 faultline.v1.GraphService/GetGraph
```

## When the check fails

`make demo-check` re-runs the check on the last saved graph (`tmp/demo/graph.json`) and log (`tmp/demo/faultline.log`).

| Output | What it means | What to look at |
|---|---|---|
| `missing required edge: A -> B` | A call that happens in every run never paired | the collector reached faultline? `kubectl … -n otel-demo logs daemonset/otel-collector-agent` (`Unauthenticated` there: the Secret holds a revoked or foreign token, see [Tokens](#tokens)); `pipeline.stats` counters `expired`, `unpairable` |
| `phantom edge: A -> B` | faultline shows a call that is in neither reference list | a pairing bug, or a new edge in a newer demo version: never add it to `optional-edges.txt` without a reason |
| `node without namespace: svc:/x` | a service lost its `k8s.*` attributes | the collector's `k8s_attributes` pod association (see `otel-demo-values.yaml`) |
| `no node is in svc:otel-demo/` | the demo runs in another namespace | install OTel Demo into `otel-demo`: the namespace is part of every node id |
| `I1 … broken` / `I3 … broken` | a span or a call was lost or counted twice | a faultline bug; keep `tmp/demo/faultline.log` |
| `faultline restarted N times` | the pod restarted during the demo; the graph comes back from the last checkpoint, but what arrived after it is replayed from the stream and the check cannot tell | `kubectl … -n faultline describe pod`, often memory |

## Step 2 demo: windows and RED

```sh
make demo-2
```

The same steps as `make demo-1`, logged as `demo-2: …`, with two stricter checks (`democheck -red`):

1. The poll in step 6 waits, still for up to 5 minutes, until every required edge also has a **final** window with `requests > 0` and `latency_samples > 0`, and every service that receives a required edge has a final window of its own. With the default 10 s windows and 30 s watermark delay the first finals appear about 40 s after traffic starts.
2. The full check also reads the last whole `pipeline.stats` line (a line with `incomplete=true` is left out) and checks, from that one line:
   - I6 — for each engine (`subjects`, `operations`, `overflow`): `offered = on_time + late_accepted + late_dropped + no_watermark`;
   - I10 — `graph.calls_total + graph.served_total = windows.subjects.offered`;
   - I11 — `operations.offered + overflow.offered = subjects.offered`, `operations.late_dropped = subjects.late_dropped`, `operations.series ≤ operations.capacity`;
   - `windows.subjects.offered > 0`, `subjects.late_dropped / offered < 1 %`, `cardinality.services_over_limit = 0`, `cardinality.operations > 0`;
   - a missing counter fails instead of reading as zero, and sums that would overflow fail too.

   A group missing from the line fails the check instead of skipping it: a step 1 image cannot pass `demo-2`.

A passing run ends with:

```
15/15 required, 2 optional, 17 edges, I1 ok, I3 skipped
RED: finals on 15/15 required edges, 12/12 receivers, 11/11 stats checks
demo-2: demo passed; graph in tmp/demo/graph.json
```

Look at the RED numbers:

```sh
tmp/bin/faultctl graph export -o json --server http://127.0.0.1:18080 \
  | jq '.edges[] | {source_index, target_index, requests: .final.requests, failed: .final.failed_requests, p95: .final.p95}'
tmp/bin/faultctl graph export -o dot --server http://127.0.0.1:18080 | dot -Tsvg > graph.svg
```

In DOT an edge reads `calls N, failed M` and under it `R/s err E% p95 D` of its last final window; `R/s` is left out when the window has requests but no observed time, while `E` and `D` stay. `observed` is 0 when the window began before the point the processor reads from, or when that point is unknown. This happens after a first start, a gap in the journal, an upgrade from a checkpoint without the `Checkpoint-Windows` header, a raised `GRAPH_MAX_NODES` when the graph had refused a service, and a restart after the clock of the journal stepped back, when the saved start lies after every time in the checkpoint. A window gets its rate again once it begins after that point. A line starting with `~` comes from the still-open window. A node reads `served …` the same way. `grpcurl` needs the `-max-msg-sz 201326592` shown above for a graph at the limits (192 MiB send limit).

`make demo-check DEMO_CHECK_FLAGS=-red` re-runs the step 2 check on the saved graph and log.

| Output | What it means | What to look at |
|---|---|---|
| `required edge without a final window with latency: A -> B` | the edge exists but no window of it has closed with latency yet | wait longer; the watermark in `pipeline.stats` (`windows.watermark_lag_seconds`) moves? |
| `receiver without a final window: B` | B received calls but none of its server spans landed in a closed window | `windows.subjects.no_watermark`, `late_dropped` |
| `I6 … != …`, `I10 … != …`, `I11 … != …` | an event was lost or counted twice between the engines | a faultline bug; keep `tmp/demo/faultline.log` |
| `subjects.late_dropped/offered >= 1%` | too many events arrived after their window retired | collector batching or clock skew; `windows.subjects.clock_skew_reassigned`, the `windows.late_drop_ratio_high` warning |
| `cardinality.services_over_limit != 0` | a service has more than 500 operations, new ones go to `__overflow__` | the `windows.cardinality_limit_reached` warning names the services; add a route rule (`ROUTE_RULES_FILE`) |
| `windows.subjects.offered == 0` | the last `pipeline.stats` line counted no events at all | the collector reaches faultline? `ingest.accepted_spans` |
| `cardinality.operations == 0` | no operation is held: no traffic in the open windows when the line was written, or the spans carry no `http.route`, `url.path` or `rpc.method` | `windows.operations.offered`; the span attributes |
| `… missing in pipeline.stats` | the log comes from a faultline without step 2 | rebuild the image: `make image kind-load` |
| required edges of the checkout path (`frontend -> checkout`, `checkout -> email`) missing after Docker Desktop restarted | the demo pods came back from the VM restart and checkout stopped finishing orders (the `email` log shows no new orders) | `kubectl --context kind-faultline-demo -n otel-demo rollout restart deployment` and run the demo again |

## Operating faultline on NATS

The skeleton runs one `faultline all` pod (the image entrypoint) and one NATS pod with JetStream, both `strategy: Recreate` with one replica. NATS runs with the accounts `APP` and `TOKENS` and a user per role, all generated by `go run ./hack/natsaccounts -out <dir>` (the config `nats-accounts.conf` is included by `nats.conf`; every user has its `.creds` file). Every newly generated account refuses a token without a key; accounts generated before this limit existed (an old `tmp/demo/accounts` that a later run reuses) stay without it until they are generated anew, and new accounts start empty (below). The roles and the provision Job take the topology variables (`PARTITIONS`, `STREAM_MAX_BYTES`, `CHECKPOINT_DIR`, `SKETCH_MAX_ENTRIES`, `TOMBSTONE_TTL`, `PAIRING_MAX_PENDING`) from the one ConfigMap `faultline-topology` through `envFrom`, so they cannot size the streams differently. `all` is the ingester and the processor in one process: OTLP is written to the partition stream `SPANS_P0`, the processor reads it back into the graph and checkpoints the graph into NATS.

### Start: what waits and what fails

| Situation | What you see | Exit |
|---|---|---|
| a variable is wrong or missing (`NATS_URL`, `CHECKPOINT_DIR`, sizes, durations) | one line on stderr naming the variable, the pod restarts | code 2 |
| `OTLP_GRPC_ADDR` or `OTLP_HTTP_ADDR` is not an IP literal of loopback (`127.0.0.1`, `[::1]`; `localhost`, `:4317`, `0.0.0.0` and `[::]` are not) and `OTLP_TLS_CERT_FILE`/`OTLP_TLS_KEY_FILE` are not set | one line on stderr naming the variable, no socket is opened | code 2 |
| `PPROF_ADDR` is set and is not an IP literal of loopback | one line on stderr: `PPROF_ADDR: "0.0.0.0:6060" is not a loopback IP literal, profiles are served inside the pod only` | code 2 |
| two of `OTLP_GRPC_ADDR`, `OTLP_HTTP_ADDR`, `API_ADDR` and `PPROF_ADDR` name one port (port 0 is never shared; `processor` opens no OTLP port and compares only `API_ADDR` and `PPROF_ADDR`) | one line on stderr naming both variables: `OTLP_HTTP_ADDR: "127.0.0.1:4317" shares port 4317 and must differ from OTLP_GRPC_ADDR ("127.0.0.1:4317")` | code 2 |
| only one of `OTLP_TLS_CERT_FILE`/`OTLP_TLS_KEY_FILE`, or only one of `NATS_TLS_CERT_FILE`/`NATS_TLS_KEY_FILE` | one line on stderr naming the missing variable | code 2 |
| `OTLP_TLS_CERT_FILE`/`OTLP_TLS_KEY_FILE` do not hold a certificate and a matching key in PEM | one line on stderr naming the variable, before the socket is opened | code 2 |
| a route template in `ROUTE_RULES_FILE` is longer than 248 bytes (249 was accepted before) | one line on stderr naming the variable, the file and the rule: `… longer than 248 bytes`; shorten the template | code 2 |
| with `NATS_CREDS_FILE`: `TOKENS_API_PREFIX` or `NATS_INBOX_PREFIX` is not set (a role or the provision Job; `faultline tokens` needs neither) | one line on stderr naming the variable: `NATS_INBOX_PREFIX: required` | code 2 |
| `TOKENS_API_PREFIX` is neither of the two prefixes | one line on stderr: `TOKENS_API_PREFIX: unknown tokens API prefix "<value>", want $JS.API. or $JS.TOKENS.` | code 2 |
| `NATS_WRITE_PROBE` is set, whatever the value | one line on stderr: `NATS_WRITE_PROBE: removed, the write probe always enforces` | code 2 |
| the settings are accepted | Info `lifecycle.version{commit, commit_time, modified, go_version}`, one line per start of `all`, `ingester`, `processor` and `provision` at every `LOG_LEVEL`, also when the start fails later: which code runs; `modified` is `true` when the source tree had uncommitted changes (an untracked file always counts in an image of `make image`; `go build` follows `status.showUntrackedFiles` of the user's git), a fact the build does not know is `unknown`, for example in an image that was not built by `make image` | — |
| `NATS_INBOX_PREFIX` is not what the creds may subscribe to (it does not match `sub.allow`, or `sub.deny` covers it) | Error `nats.inbox_prefix_denied{prefix, hint}`: `prefix` is the value of `NATS_INBOX_PREFIX`, `hint` is `NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; take the value from the generator output`; the role and the provision Job log the same line, and in a cluster every probe on the connection names it until a reconnect | code 2 |
| NATS is not up yet | Warn `nats.unreachable{reason=dns\|…}` at once, then Warn `lifecycle.still_waiting{state=connecting}` every 30 s, the first one 30 s after the start; `/readyz` 503. `Authentication Timeout` in `last_error` means that NATS is up but dropped the link before our credentials came: the link or the server is too slow, or `authorization.timeout` of the server is too short | waits until SIGTERM |
| another pod holds the partition lease | `/readyz` 503 in `waiting_lease`; the old pod's lease expires within 25 s if it was killed | waits until SIGTERM |
| the streams are missing or being repaired | Warn `lifecycle.still_waiting{state=waiting_streams}` | waits until SIGTERM |
| a stream, `DLQ` or a checkpoint or lease bucket is missing, a dedup window, checkpoint bucket or lease TTL is below the wanted one, or the streams carry an older `config_version` | Warn `nats.streams_not_ready{hint="run faultline provision"}`, then `lifecycle.still_waiting{state=waiting_streams, hint}` every 30 s; the role creates and repairs nothing, `faultline provision` ends the wait | waits until SIGTERM |
| `max_bytes`, `compression` or `allow_direct` of a stream differ, a dedup window is longer, or a bucket is larger than wanted | Warn `nats.stream_notes{diff, bucket, want, <field>, ratio}`, one per difference: `bucket` names the stream or bucket, the key named after the field (`max_bytes`, `duplicate_window`, `max_age`, …) holds what NATS has, `ratio` = found / wanted is there only for a bounded checkpoint bucket or lease limit (above 1 when it is larger); the role serves | — |
| an immutable field drifted (`subjects`, `retention`, `discard`, `storage`, `replicas`, `max_age`, `max_msg_size`, the `partitions` metadata, bucket storage, replicas or limits), or the streams carry a newer `config_version` | Error `nats.topology_drift{diff, hint}`: `diff` names stream, field, wanted and found value; the hint points to `faultline provision` and [the runbook](#streams-changing-partitions-or-replicas) | code 2 |
| the token bucket is missing, or its group has no leader or no quorum | `/readyz` 503 in `waiting_tokens`, Warn `lifecycle.still_waiting{state=waiting_tokens}`; `faultline tokens init` ends the wait | waits until SIGTERM |
| the token bucket config lets grants in or hides them (`tokens.ErrBucketDrift`) | Error `lifecycle.start_failed` with the hint to run `faultline tokens init` and, if it reports that the bucket needs recreating, [the runbook](#tokens--recreate-the-bucket) | code 1 |
| a link of the role may write the token bucket: a stream or account JetStream API call on `KV_ingest_tokens` (in a cluster also `ACCOUNT.STREAM.MOVE` / `CANCEL_MOVE`) or a token key is not denied | Error `nats.write_not_denied{stage=conn/write_probe, link, open, hint}`: `link` names the first such link, `open` the subjects its permissions let through | code 2 |
| the write probe got no answer within 2 s for some subject of a link, or could not read the user's account in a cluster | Error `nats.write_probe_unresolved{stage=conn/write_probe, link, unresolved, hint}`: `link` names the link, `unresolved` the subjects without an answer; the start is held up to 2 s per link | code 1 |
| the checkpoint is damaged or lost | Error `checkpoint.restore_failed{hint="CHECKPOINT_RECOVERY=discard:p0:…"}` | code 1 |
| the checkpoint is good, but a limit was lowered, a window setting was changed or a newer image wrote it | Error `checkpoint.restore_failed{cause, hint}`: the hint says first how to keep the graph (`put MAX_SERIES back to at least 100000`, or start the newer image), do that; the `CHECKPOINT_RECOVERY=discard:p0:…` after it deletes the saved graph | code 1 |
| another program holds the port of `PPROF_ADDR` | Error `lifecycle.start_failed{stage=pprof/listen}`, `error` names the address; the role does not start without this port, set `PPROF_ADDR` to a free one or leave it empty | code 1 |
| a port is open | Info `lifecycle.listening{layer, component, address}`, one line per listener at every `LOG_LEVEL`: `component` is `pprof`, `api`, `otlp` or `otlp-http`, `address` is the address the socket holds, also when the variable names port 0 | — |
| everything is up | Info `lifecycle.state{state=serving}`, `/readyz` 200 | — |

`/healthz` is the liveness probe and answers 200 while the process runs, including while it waits for NATS, the token bucket, the lease or the streams; `/readyz` is the readiness probe and answers 200 only while serving. Never put `/readyz` on a liveness or startup probe: a standby waits for the lease without a limit. If you add a startup probe on `/readyz` anyway, give it at least 80 s, the restore budget at the defaults.

`faultline provision` creates or updates the streams `SPANS_*`, `DLQ` and the checkpoint and lease buckets to exactly the wanted limits from the same variables as the roles (`CHECKPOINT_DIR` included), then exits 0; two runs at once converge. It logs at `LOG_LEVEL`; `faultline tokens` does not read that variable and logs warnings and errors only. It runs once after NATS is up and before the roles with the `provisioner` creds; creds that cannot create streams exit 2 with `these creds cannot create streams — use the provisioner creds`. A stream shrunk below what it holds logs Warn `provision.shrunk_below_usage{diff, bucket, want, used, ratio}` (nothing is evicted, publishing waits for the reader); a checkpoint bucket that holds more than wanted keeps its current limit with Warn `provision.used_above_want{diff, bucket, want, used, ratio}` (`used` is what the bucket holds, `ratio` = used / want), and the next provision after the space is freed sets the wanted limit. In the demo `make demo-1` runs it as the Job `faultline-provision` (`deploy/dev/provision-job.yaml`, outside the kustomization: a Job is immutable, so each run deletes and creates it; the Secret `faultline-provisioner-creds`, the ConfigMap `faultline-topology` and an `emptyDir` for `CHECKPOINT_DIR`).

### streams: room for the limits

NATS promises every stream the space of its limit. When it promises more than `max_file_store`, the streams stop together as they fill up, and the clean-up with them. One NATS server refuses such a stream itself. In a cluster NATS judges a new stream by reports of the servers that can be a second old, so `faultline provision` waits 1.5 s before it creates each stream with a limit there. That is enough while the servers keep up; a server or a network that is half a second behind can still get one stream too much. Give `NATS_URL` a server of the cluster: a leaf node with neither a cluster name nor a `server_name` looks like one server, and `provision` would not wait. The first `provision` takes about 5 s for one partition and 54 s for 16; when nothing is missing it waits for nothing. Its budget is 2 minutes, enough for about 35 partitions: with more it ends with code 1 and `provision.timed_out`, run it again and it goes on from there.

- **NATS refuses for space:** `provision` ends with code 2, also when a placement tag rules out other servers. In a cluster it asks once more for a new stream, after 1.5 s; a raised limit is asked once. While a server has not reported yet, or is at `max_ha_assets`, it keeps asking and can end with code 1 after 2 minutes. The last line has the refused stream, the answer of NATS, the size all streams need together and the settings to change; on a server that holds nothing else the size can be copied into `max_file_store` as it is. Streams made and limits raised before stay: change the settings and run `provision` again.
- **The size in the line** is for one server that holds a copy of every stream. Add what else is reserved there: other programs, and a checkpoint bucket that kept a larger limit because it holds more (`provision.used_above_want`). `faultline tokens init` needs 1 MiB more. It does not wait for fresh reports: run it again if the space was freed a moment ago, and right after another new stream it can get that 1 MiB although it is not there. A storage limit of the account counts every copy: with three copies it needs three times the size.
- **`max_file_store` was lowered under what is reserved:** NATS refuses every change, also a smaller limit. Raise it back, run `provision` with the smaller limits, then lower it.
- **One limit goes up and another down in the same space:** `provision` changes the journals first, then the checkpoint buckets, and NATS judges each change alone. If it refuses, run `provision` with the lower limit first, then with the raised one.
- **More servers than copies:** the streams spread, and one can be refused although the free space of all servers together would be enough for it.
- **A limit is raised in a cluster:** it must fit on every server that holds the stream and on the one that leads the metadata. If one of them has no room, the servers with room can keep the new limit and that server the old one, and once in a while NATS still answers "done" (code 0). Raise `max_file_store` on every server first. If that was forgotten, raise it on the server without room, restart that server and run `provision` again: then every server has the new limit. A config reload is not enough: a checkpoint bucket keeps the old limit there. Do not restart that server before it has room: it can lose its copy of the stream. A second run with nothing changed proves nothing, it can answer "done" too; what each server has is in its `/jsz?accounts=1&streams=1&config=1`.
- **Not seen:** the free space of the disk under `max_file_store`, streams without a limit, and a stream with a limit that something else creates in the same second.

### streams: changing partitions or replicas

`provision` cannot change an immutable field: it exits 2 with Error `nats.topology_drift{diff}`.

- `STREAM_REPLICAS`, no loss: with the `provisioner` creds run `nats stream edit <stream> --replicas N` for every `SPANS_P<n>`, `DLQ`, `KV_checkpoint_pointers`, every `OBJ_checkpoints_p<n>` and `KV_leases`, then `faultline provision`; edit every stream named in `diff`, repeat until `faultline provision` exits 0.
- A checkpoint bucket with a `max age` set by hand (`diff` says `… has max age 1h0m0s; want 0s`): NATS would delete the saved graph, or the pointer to it, once it is that old, so the roles and `provision` refuse the bucket, and `provision` does not repair it. With the `provisioner` creds run `nats stream edit <stream> --max-age 0` for the stream `diff` names, then `faultline provision`; the saved graph stays.
- `PARTITIONS` or the storage of a stream: stop the roles, delete **all** `SPANS_*` streams (`nats stream rm SPANS_P<n>`; `PARTITIONS` changes the metadata of every stream), run `faultline provision`, start the roles. **The spans not yet read from a deleted stream are lost.** The processor restores from the last checkpoint if its bucket survived.
- A stream without `config_version` (created before the topology was versioned) exits 2 the same way and is fixed by the same deletion.

A newer `config_version` means the image is older than the topology: roll the image forward instead.

`provision` sets exactly the wanted limits, in both directions. A limit grown by hand (`nats stream edit --max-bytes`, a bigger bucket) is rolled back by the next `faultline provision`, or by the next demo run: change the variable in `faultline-topology` instead, then run `provision`. A change of the lease constants (the lease TTL) between two images is not applied by the roles: a role whose lease bucket is shorter than the wanted one waits in `waiting_streams` and the holders stay stopped until `faultline provision` of the new image has run.

### Alerts

| Rule | Severity | Why |
|---|---|---|
| any line with `level=ERROR` | page | one Error per run names the incident |
| `msg ∈ {lifecycle.stop_failed, lease.lost} ∧ followup=true` (Warn) | ticket | a stop failure or a lease loss next to an incident that already paged: one page, one ticket for the leak; ship this rule together with the page rule |
| any Warn with `state=raised` | ticket | a self-alert: what each one means and what to do is in [Self-alerts](#self-alerts). `state=cleared` (Info) is its end |
| Warn `otlp.export.overloaded` | ticket | the stream is full: senders get `RESOURCE_EXHAUSTED` with `RetryInfo`, on 4318 `429` with `Retry-After: 1`. A slow or silent journal is Error `otlp.export.unavailable` instead, `UNAVAILABLE` or `503` for the sender |
| Warn `lifecycle.still_waiting{state=connecting}` or `{state=waiting_streams}` lasting minutes | ticket | NATS is down or JetStream is out of storage |
| Warn `otlp.admission.rejected` | none, see runbook | a retryable refusal before the body is decoded: [Refusals with `RESOURCE_EXHAUSTED`](#refusals-with-resource_exhausted) |
| Warn `otlp.export.too_slow` | none, see runbook | a body not delivered within the 15 s hold limit, the client retries: [Refusals with `RESOURCE_EXHAUSTED`](#refusals-with-resource_exhausted), row `slots` |
| Warn `otlp.http.refused` | none, see runbook | a request 4318 cannot serve, the client does not retry it: [OTLP/HTTP on 4318](#otlphttp-on-4318) |
| Warn `otlp.http.server.failed` | none, ticket for lasting TLS errors | a TLS handshake on 4318 that did not finish: a port scan, a TCP probe, a client without TLS or one that does not trust the certificate; the client sees its connection closed, after a `400` if it spoke plain HTTP. Scans and probes stay none. A ticket: for minutes the `error` carries `remote error: tls:` (the peer refused the handshake, for example it does not trust the certificate), `client offered only unsupported versions` (a client below TLS 1.3), `unsupported application protocols` (no `http/1.1` in its ALPN) or `read budget of the connection is spent` (more than 8 KiB sent before the handshake ends, usually a large client hello: offer fewer ALPN names or a shorter session ticket). Such lines show that some peer sent this, not that it is a real client: anyone who reaches the port can produce them, so check your senders first. Their absence proves nothing: all causes share one line per 10 s, so a scan can hide a certificate failure (`suppressed_lines` above 0 means lines were dropped), and 4317 logs no failed handshake at all; the senders' own logs are the proof. The same event at Error, a failing `Accept` for example, pages |
| Warn `otlp.connections.refused` | none, see runbook | a new connection closed at accept, the client retries: [`otlp.connections.refused`](#otlpconnectionsrefused) |
| Warn `lifecycle.forced_stop` | none | a normal outcome: a server closed by force whose goroutine exited, or unflushed tracing |
| Warn with a `msg` that starts with `http:` or `http2:` | none | net/http itself reports a problem of the API port or the pprof port, most often a client that broke the HTTP/2 protocol. A repeated `http: Accept error` means that the process cannot take new connections, usually too many open files |
| Warn `api.busy{reason, procedure, suppressed_requests}` | none | the graph API refused a request; the client got `RESOURCE_EXHAUSTED` with the time after which to try again, no data is lost. `slots`: all slots of `GetGraph`, or of reflection, were taken. `response_budget`: the answers being sent fill `API_RESPONSE_BUDGET`, usually one slow reader of a large graph. At most one line per reason and interval (`limit.LogInterval`), `suppressed_requests` counts the others, which may be of another `procedure`; the exact numbers are `api.refused{slots, response_budget}` in `pipeline.stats` of `processor` and `all` |
| Error `api.get_graph_failed{cause, error, suppressed_requests}`, Error `api.panic{procedure, type, stack, suppressed_requests}` | page | a request of the graph API failed, the client got `INTERNAL` without the cause. `api.get_graph_failed` has it in `error`; right after a start it can be that no graph is published yet (`cause=no_graph`). `api.panic` has the `type` of the panic, never its value, and the `stack`. Each is written at most once per interval (`limit.LogInterval`) and `cause`, or `type` of the panic, `suppressed_requests` counts the others; the exact numbers are `api.failed{no_graph, dangling_edge, other}` and `api.panics` in `pipeline.stats`. Warn `api.reject_write_failed` and Warn `api.body_deadline_failed` are limited the same way and need no action |
| Warn `api.deadline_exceeded{stage, procedure, suppressed_requests}` | none | a graph request ran out of time; the client sees it, no data is lost. `body`: the client sent the headers and not the body. `graph`: the time of the client or of the server was over before the graph was taken. `answer`: the client did not read the answer in time, usually a slow network or a stalled reader. At most one line per stage and interval (`limit.LogInterval`); the exact numbers are `api.deadline_exceeded{body, graph, answer}` in `pipeline.stats`. A client that closed the connection is not counted, and neither is a stalled reader of a small graph over HTTP/1.1: the whole answer fits into the buffers of the server |
| Warn `nats.closed_by_force{connection, reason}` | none | NATS did not end this connection in time (0.35 s) at a stop, so it was closed by force; a role and `faultline provision` log it. It does not change the exit code and it says nothing about what was saved: `lifecycle.stop_failed` names the layers that did not finish, and the code is 1 then. `reason` says what held the connection: a write stuck in the socket, a dial under way, or no answer from NATS |

### Self-alerts

faultline watches itself and logs one line when an alert starts (Warn, `state=raised`) and one when it ends (Info, `state=cleared`). The name of the alert is the `msg` of the line. Every `pipeline.stats` line, once in 30 s, also carries the group `alerts` with the state of every alert of the role. The last line of a stopping process has `final=true`; `incomplete=true` beside it means that the stop budget ended first and some groups are missing. The states of an alert:

| State | What it says |
|---|---|
| `raised` | the alert is on; it stays on while its source is silent, because silence proves no recovery |
| `ok` | the last answer of the source was good |
| `unknown` | nothing proves either: the source has not answered yet or its answer is too old, a ratio has too little traffic, or a bad value has not lasted long enough to raise the alert |

`ingester` prints 10 alerts (`auth.*`, `nats.*` and `journal.stream_near_full`), `processor` 17 (`windows.*`, `pairing.*`, `graph.limit_reached`, `feed.lag_high`, the other `journal.*`, `checkpoint.stale` and `nats.*`), `all` prints all 24. Every replica judges for itself, so one cause can raise the same alert on each `ingester`. The `auth.*` alerts, `nats.write_not_denied` and `nats.write_probe_stale` are explained under [Tokens](#tokens).

When several are on, start with the first of them in this list: `auth.token_directory_stale` (all ingest is refused), `nats.state_unread` (the roles are blind, the alerts about the journal rest on it), `journal.stream_near_full` (soon all ingest is refused), `journal.sequence_gap` (records are lost), `feed.lag_high`, `checkpoint.stale`, `journal.poison_records`, `windows.watermark_lag_high`, then the rest.

| Alert | What it means | What to do |
|---|---|---|
| `nats.state_unread` | for more than 60 s a partition of the journal was not read, or was read but the position of the processor does not fit it. `worst` in the line names the partition, what was read and the reason, for example `p0/stream/no_quorum` | by the reason in `worst`: see the table below |
| `journal.stream_near_full` | a partition of the journal holds more than 85 % of its `MaxBytes` (the group `stream`). A full partition refuses ingest with `RESOURCE_EXHAUSTED` | is a processor running and is `checkpoint.stale` or `feed.lag_high` on? The journal is freed only behind a checkpoint. If both are quiet, the limit is too small for the traffic: raise `STREAM_MAX_BYTES` and run `faultline provision` |
| `feed.lag_high` | the oldest record that is not finished has waited more than 30 s (`feed.lag_at_least_seconds`). It is on 36 s to 66 s after that record was written; up to 96 s when the processor does not even read the record | is `feed.dead_letter_stalled_seconds` printed? Then the `DLQ` does not take a broken record and reading waits for it. Otherwise look at `feed.read`: if it grows, the processor is too slow for the traffic; if not, it hangs, restart it. The age is the time of NATS minus the stamp NATS gave the record, so the alert relies on NATS nodes whose clocks are in step (NTP): after a change of the stream leader a difference between two nodes shows in it |
| `checkpoint.stale` | work that is already applied is in no checkpoint for longer than a healthy processor ever needs (`checkpoint.unsecured_at_least_seconds`). The limit is 60 s, more with a long `CHECKPOINT_INTERVAL`, `EARLY_FIRE_PERIOD` or upload; it is printed as `threshold`. The journal is not freed while it lasts | `checkpoint.last_failure`, `skipped` and `spool_failed` say which step fails, see below. `unknown` with a large `unsecured_at_most_seconds` proves nothing yet: an old record was applied a short while ago. Look at `feed.lag_high` and `journal.poison_records` first, the record may only have waited in the queue. Then look at the checkpoints: is `checkpoint.last_failure` printed, does `committed_through` grow, does the processor keep restarting (Info `lifecycle.feed_resumed`)? One that dies before its first checkpoint shows this state every time |
| `journal.sequence_gap` | the processor found numbers missing in the stream: records disappeared before it read them (`feed.sequence_gap_records`) | find who purged the stream or restored its volume; the spans of the gap are not in the graph and cannot be recovered. `feed.before_start_records` is a different number and raises no alert: records that a start without a checkpoint got although they are older than the start of the journal it had read, and left out. It is printed only when there are any. Either a NATS node had not yet applied a removal of records, then nothing is lost, or the stream lost data and its numbers went back, to 1 or only by a few, then these are new records, or old ones that came back with a restored copy, and none of them are in the graph. To tell the two apart, first take `feed.read_through` from the last `pipeline.stats` line and only then ask `nats stream info <stream>`; in the other order a healthy stream can look as if it had lost data. If the stream has a leader, a last sequence below `feed.read_through` proves that the stream lost data. An equal or higher one proves nothing: the new numbers may have passed the start already. Then look in the log for an earlier alert `nats.state_unread` with the reason `position_beyond_tail`; if there is none, that proves nothing either: treat the records as lost and find out who restored the volume |
| `journal.poison_records` | a record could not be decoded and was moved to the stream `DLQ` (`feed.dead_lettered`) | look at the messages of `DLQ`: a damaged record or a foreign writer. A record of a newer ingester is not the cause: the processor does not move it to `DLQ`, it stops with Error `lifecycle.component_exit`. While `feed.dead_letter_stalled_seconds` is printed the `DLQ` cannot be read or does not take the record, and reading waits for it: that shows as `feed.lag_high`, this alert comes only after the `DLQ` took the record |
| `journal.heartbeat_conflict_unread` | the idle heartbeat met a record that the feed has not read (`feed.heartbeat_conflicts_unread`): windows of a silent stream are not closed | is `feed.read` growing? If not, the consumer is stuck: restart the processor, it resumes from its checkpoint |
| `pairing.saturated` | more calls wait for their second half than `max_pending`, the oldest were dropped (`pairing.evicted`): edges are missing calls | raise `PAIRING_MAX_PENDING` together with `GOMEMLIMIT`, or shorten `PAIRING_TTL` |
| `pairing.tombstones_evicting` | the memory of finished calls is full (`pairing.tombstone_evicted`): a span sent twice may be counted twice | shorten `TOMBSTONE_TTL`, or raise `TOMBSTONE_MAX` together with `GOMEMLIMIT` |
| `graph.limit_reached` | the graph holds as many services or edges as it may, and in the last report new ones were left out: the map is not complete (`graph.node_overflow`, `graph.graph_overflow` and `graph.unanswered_overflow` count what was left out) | does a sender put a pod id or another changing value into `service.name`? Correct that first. If all services are real, raise `GRAPH_MAX_NODES` or `GRAPH_MAX_EDGES` together with `GOMEMLIMIT` |
| `windows.watermark_lag_high` | the event time stands still or is far behind the clock | does traffic arrive (`ingest.accepted_spans`), is `feed.read` growing? |
| `windows.late_drop_ratio_high` | more than 1 % of the calls came after their window had closed | the senders' queues and retries; `WATERMARK_DELAY` |
| `windows.clock_skew_ratio_high` | more than 1 % of the calls carry a time ahead of the clock | NTP on the hosts that send |
| `windows.cardinality_limit_reached` | a service has more operations than the limit, the rest are counted together in its overflow series; the line names it in `services` | route rules for that service (`ROUTE_RULES_FILE`), or `MAX_OPERATIONS_PER_SERVICE` |
| `windows.series_limit_reached` | the number of series of all services together is at its limit | the same route rules, or `MAX_SERIES` together with `GOMEMLIMIT` |
| `windows.sketch_budget_exhausted` | the memory for latencies is full: the lowest values of a series were merged into higher ones (`sketch.collapsed_adds`), so its percentiles read too high, the median first and in a small series also p95 and p99; or samples were dropped (`sketch.dropped_samples`). The answer of the API does not mark such rows; requests and errors stay exact | `SKETCH_MAX_ENTRIES`, together with `GOMEMLIMIT` |

The reasons of `nats.state_unread`. `stream` in `worst` is the reading of the journal itself, `position` is the place of this processor in it. While the journal cannot be read, the position cannot be judged either: `position` then carries the reason of the failed reading.

| Reason | What it means | What to do |
|---|---|---|
| `no_answer` | NATS did not answer within 2 s, or answered that it cannot serve now. A role without the right to ask gets no answer either | the network and the NATS pods; Warn `nats.disconnected{connection=control}` in the same log. If the connection is fine, the rights: the user of the role must be allowed to publish to `$JS.API.STREAM.INFO.<stream>` |
| `no_leader`, `no_quorum` | a node answered, but the stream has no leader, or its leader does not see most of its replicas. Such an answer may be old, so it is not used | which NATS nodes are down or cut off; it ends by itself when most of them are back |
| `missing` | the stream does not exist | who deleted it: the records in it are gone. Run `faultline provision`, then restart the roles |
| `failed` | any other failure. With `stream`: NATS answered with an error that has no name here. With `position`: the same, or the stream was deleted and created again while the processor was reading it | `nats stream info <stream>` with the same user shows the error. If it shows none and the reason is of `position`: restart the processor |
| `position_beyond_tail` | the processor has finished more records than the stream has: the stream went back in time, for example its volume was restored from an older copy. New records get numbers the processor has already passed. If the stream grows past the old position within a minute, this alert does not come | find out who restored it, and before any restart compare two numbers: the last sequence of the stream (`nats stream info <stream>`) and the position of the checkpoint (`checkpoint.committed_through` in the last `pipeline.stats` line). **Last sequence below the position:** a restarted processor does not serve and exits with code 1; Error `lifecycle.start_failed` says `checkpoint position is outside the stream` with both numbers. `CHECKPOINT_RECOVERY=discard` does not help while the stream is shorter, there is no command for this state yet. **Last sequence at the position or above it:** new records have filled the numbers up. A restarted processor starts and serves, a running one goes on, and both skip the new records whose numbers are not above the position. Those records are lost without a count: `feed.sequence_gap_records` stays 0, `journal.sequence_gap` is silent, and the next checkpoint removes them from the stream. So waiting, or restarting until it works, turns the refusal into this loss. This is a known limit (backlog B59) |
| `records_gone` | records after the position of the processor were removed before it read them | the same people and tools as for `journal.sequence_gap` |
| `not_read_yet` | the journal was not read since the start of the process | it ends by itself with the first answer; if it does not, look at the connection as for `no_answer` |

A `feed.lag_high`, `checkpoint.stale`, `journal.stream_near_full` or `nats.*` alert is `ok` only while NATS answers. If one reading is missed, `feed.lag_high` prints `unknown` instead of `ok` in that report: its reading is then 36 s old, and nobody can say that no record waits longer than 30 s. `checkpoint.stale` can do the same when uploads are slow and its oldest unsaved record was already older than about 24 s. The other alerts do not change. After two missed readings (more than 60 s) every `ok` that needs a reading becomes `unknown` and `nats.state_unread` is raised. When the process itself was frozen for about a minute (a suspended machine, a paused container), `nats.state_unread` may come for one report, although NATS is healthy. An alert that is raised stays raised all the while. `nats.write_not_denied` and `nats.write_probe_stale` need the same proof: without an answer on the `control` connection in the last 60 s an `ok` becomes `unknown`. Any answer of JetStream counts, also an error such as "stream not found": it proves that NATS is alive, and `nats.state_unread` speaks about the journal itself. "No responders" does not count: the server says that nobody serves the request, and the reason is `no_answer`. Two things this `ok` does not prove. The probe of the rights runs every 10 minutes and after a reconnect, so a right that was opened without a reconnect shows up to 10 minutes later. And the answer on `control` says nothing about the connections `publish` and `feed`: if one of them goes silent, both alerts stay `ok` until its next probe.

The other three `journal.*` alerts count what this processor has read itself. They print `ok` also while it cannot read the journal at all: that is what `nats.state_unread` and `feed.lag_high` are for.

The lag and the age of unsaved work are printed as two bounds, `…_at_least_seconds` and `…_at_most_seconds`: the truth lies between them. An alert is raised when the lower bound is over the limit and is `ok` when the upper bound is not. In between nothing is proven: a raised alert stays raised, any other is `unknown`. A missing upper bound means that nothing proves one.

The line of an alert about the partitions of the journal (`feed.lag_high`, `checkpoint.stale`, `journal.stream_near_full`, `nats.state_unread`) also carries `worst`, the partition with the largest lower bound, and two numbers of partitions: `above`, those proven to be over the limit, and `unknown`, those for which nothing is proven. A partition is counted once. For `nats.state_unread` `worst` also names what was not read, the older of the two when both the stream and the position are missing.

Counters in the groups `journal`, `feed`, `checkpoint`, `lease` and `ingest` run from the start of the process. Two fields cover only the time since the previous line. `checkpoint.pause_max_ms` is the longest pause for a checkpoint. `journal.puback_p99_ms` names the bound of the histogram the 99th percentile falls under; `puback_p99_over_ms` instead means it is above the last bound, and neither field means that no write was acknowledged and none timed out. Read it together with `journal.interrupted`: an export its client gave up on is counted there and not in the histogram, so clients that give up early hide a slow NATS from the percentile.

In the group `journal` the fields `published`, `duplicates`, `failed` and `encode_too_large` count records, one per partition an export touches; `interrupted`, `doomed` and `closing` count exports. With the single partition served today an export is one record, so it is counted exactly once.

A checkpoint that is due goes through two stages, and the group `checkpoint` shows each of them.

- The processor writes the image to a spool file in `CHECKPOINT_DIR`. `spool_failed` counts the failures of this stage by step: `begin` (the file cannot be opened), `write` (the image cannot be written) and `close` (the file cannot be finished). A full disk shows as `write`, or as `close` when only the last part of the image, up to 1 MiB, does not fit. The text of the error is not kept: check the free space and the rights of `CHECKPOINT_DIR`. If `last_failure` is `lease_lost` or `pointer_foreign`, the disk is not the reason: the upload has ended, and a checkpoint that still comes counts under `begin` or `close`. A failure of this stage does not change `last_failure`.
- The upload sends the file to the bucket and moves the pointer to it. `last_failure` names the step that failed and, after a slash, the cause when it has a name: `upload/bucket_full` is a full checkpoint bucket, `upload/timeout` is a NATS that did not answer. A bare step, such as `upload`, is a cause without a name, for example a spool file that cannot be read back; the text of the error is not kept. `lease_lost` and `pointer_foreign` are causes without a step, and after either this processor writes no more checkpoints. `lease_lost`: a later processor has the partition. `pointer_foreign`: the pointer is missing, damaged or older than this processor, so look at the checkpoint bucket and not for a second processor.

`skipped` counts, by reason, the checkpoints that were not tried or were given up. Do not add the reasons up: `final_skipped` means that the final checkpoint of the stop reached the upload and did not land, for whatever reason. It may come on top of another reason or of `last_failure`; alone it means that the stop had no time left to start the upload of the final checkpoint. Only `retention_suspended` is about a checkpoint that landed: the lease was suspended, so the journal behind it was not trimmed.

`last_failure` and `last_sweep_error` (the cause alone) stay after the recovery. A failure in the spool or before the pointer moves is over when `committed_age_seconds` is small again. The age says nothing about two others. After `commit` the checkpoint is in place but the journal behind it was not trimmed: it is over when `feed.purged_through` grows again (`feed.purge_failures` does not count every such failure). A failed sweep leaves old objects in the bucket and does not stop checkpoints either, and no field says that it recovered: watch `skipped.bucket_full` and `upload/bucket_full`.

A late Error `lease.lost` can arrive up to about 10 s after the partition stopped (the layers above it stop first); it is the same incident, no extra rule.

There is no ticket rule for Warn `lifecycle.component_exit{followup=true}`: it is a layer stopping after an Error that already paged, and no resource leaks behind it.

### Stop: grace 30 s and no preStop

SIGTERM stops the layers in reverse: the journal reader (`tails`), OTLP, journal, the partition (drain, final checkpoint, lease release), stats, token directory, NATS connection, HTTP, tracing, pprof. Their budgets add up to 23.2 s at `PUBLISH_TIMEOUT=3s` (22.2 s at the default 2 s; without pprof 0.5 s less each); with 2 s for the kubelet that is 25.2 s of `terminationGracePeriodSeconds: 30`, so 4.8 s are left. `TestStopBudgetOfEveryRoleFitsItsGracePeriod` reads the grace from `deployment.yaml` and fails if they stop fitting. There is no `preStop`: with `Recreate` and one replica nothing routes traffic to a terminating pod, and every second of `preStop` comes out of the same 30 s: a `sleep 5` would be 0.2 s too long. When the ingester and the processor get their own Deployments, each gets grace 20.

### Full stream, restarts and what is lost

- The stream keeps up to `STREAM_MAX_BYTES` (2 GiB) and refuses new messages when full. The exporter gets `RESOURCE_EXHAUSTED` with `RetryInfo` and retries. A span whose export got OK is in the stream, was flushed to the disk before the answer, and is not lost by any restart of the faultline pod or of NATS ([The disk of NATS](#the-disk-of-nats)).
- A faultline pod restart restores the graph from the last checkpoint and replays the stream from there.
- A processor killed by `SIGKILL` at any moment (while it uploads a checkpoint, moves the checkpoint pointer, purges the stream below it, restores, or reads the stream) comes back to the same graph as a run that was never killed: the pointer only moves to a complete object, the stream is purged only below a committed pointer, and the restart reads from the pointer position. A lost answer (the write was done, the process never learned it) is the same as a kill after the write. The next pod waits for the 25 s lease of the killed one. `TestAKilledProcessorRestartsToTheSameGraphAsAnUninterruptedRun` kills the binary at 7 fixed points and 3 random ones — after the k-th record delivered from the stream or the k-th answered checkpoint write (`TEST_KILL_SEED` replays a run); the windows, the waiting halves of calls and the counts are all in the checkpoint it restarts from, and the graph without kills is checked against the records. `make test-stress` runs 10 random points with the real lease TTL, `TestAKilledIngesterLosesNoAcknowledgedRequest` (every export answered OK before a `SIGKILL` of the ingester is in the graph) and `TestALeaseLostWhileServingStopsWithoutRelease` (a processor whose lease was taken exits with code 1 and leaves the new holder's key).
- NATS keeps JetStream on the claim `nats-store` (6 Gi, `ReadWriteOnce`, the default storage class, `standard` in kind). Deleting or recreating the NATS pod (`Recreate`, an edit of `nats.conf`: `configMapGenerator` gives the ConfigMap a new hash and the NATS Deployment rolls) keeps the stream, the checkpoints, the lease and the token bucket: the new pod mounts the same claim. While NATS is away a running `all` cannot renew its lease: when that lasts past the 25 s lease (Warn `lease.suspended` 20 s after the last renewal) it logs Error `lease.lost` (a page), exits with code 1 and restarts from the last checkpoint. The claim goes away only with the namespace or the cluster (`make demo-down`). Production storage (three replicas) is step 11.
- Sizes: `PARTITIONS × (STREAM_MAX_BYTES + 4.4 × worst checkpoint image) + DLQ 1 GiB` = 2 GiB + 838.9 MiB + 1 GiB ≈ 3.8 GiB fits `max_file_store: 5GB`, which fits the 6 Gi claim. The checkpoint spool (`CHECKPOINT_DIR`) needs two worst images plus 64 MiB, 445.3 MiB for `all`; its volume has 512 Mi. `max_payload: 8MB` covers the largest record with its headers. `TestTheSkeletonNATSHoldsWhatTheAllRoleWrites` checks the claim, the spool and `max_payload` against the runtime loaders; `TestEveryDevVolumeTakesASecondProvision` runs `provision` on this `max_file_store`.

### The disk of NATS

`nats.conf` sets `sync_interval: always`: NATS flushes every record to the disk before it confirms it, so an exporter gets OK only for spans that are on the disk. Without this line NATS flushes once in 2 minutes, and a power cut or a crash of the operating system takes everything confirmed since the last flush. `make dev-nats` and the load runs use the same setting. Checkpoints, the lease and the token bucket are flushed the same way.

| What happens | One NATS server | Three servers, three replicas |
|---|---|---|
| the NATS process is killed | nothing confirmed is lost, with or without this setting | nothing confirmed is lost; run only with a flush once a second, not with this setting |
| power or the operating system fails on one machine | nothing confirmed was lost in 257 simulated power cuts; one more cut, made on purpose, lost everything: use ext4 or xfs, see below | nothing confirmed was lost in 31 simulated cuts of one or two machines. After a cut of two, the copies can differ for a while: in 4 of 6 cuts they still did 30 s after the start |
| power fails on all three at once | | give each machine its own power. A cut soon after a purge can leave the stream stuck, and confirmed records in it cannot be read (NATS 2.15.4). The processor purges after each checkpoint, about every 10 s, so this moment is not rare. Simulated: 8 of 8 cuts made on purpose in that order, and 2 of 100 at varied moments |
| the disk dies, or its volume is restored from an older copy | what was on it is lost | a disk that dies on one machine loses nothing: the others hold a copy |
| the disk reports a flush it did not do | not protected | not protected |

The simulated cuts drop every byte that was not flushed; no machine was really switched off. The kills were run on real servers. The last two rows are reasoned, not run.

**Use ext4 or xfs for the disk of NATS.** When a purge empties the whole stream, NATS puts a new folder in place of the old one and does not flush the parent folder. The processor does such a purge in quiet periods. If the parent folder is flushed later and then the power fails, a file system that keeps a new folder name only after a flush of its parent can lose every record written since that purge. The simulation lost everything in the one cut made this way under that strictest rule, and nothing in 3 cuts under the rule of ext4. We have not seen our program cause the later flush. The rule of ext4 is a model, and xfs was not simulated.

**What the disk must do.** One stream confirms about `1 / flush time` records per second on one server. An OTLP request becomes one record, so 50 000 spans per second in batches of 512 are 98 records per second. For one server the typical flush, the 50th percentile, must take 5 ms or less: that gives 200 records per second, twice the need. A disk that needs 10 ms, such as a hard drive, has no reserve. Three servers with this setting were not measured on three separate disks. To measure a disk, run this in a directory on it and read the 50th percentile under `fsync/fdatasync`; the test file is deleted at the end:

```sh
fio --name=flush --directory=. --rw=write --bs=27k --size=256m --ioengine=sync --fsync=1 --unlink=1
```

**What it costs**, measured with one server and records of 27 KB:

| Disk | Flush of a record | 98 records per second | Most records per second |
|---|---|---|---|
| GitHub Linux machine, ext4 | p50 0.28 ms, p99 0.54 ms | 10 minutes, none refused; confirmed in p50 1.0 ms, p99 7 ms, the slowest 1.1 s; disk busy 4 % | 2 900 to 3 400; with a flush once a second 15 000 to 50 000 |
| MacBook M1 Pro | 4 to 5 ms | p99 8 to 14 ms; disk busy 42 to 45 % | about 200 |

At 98 records per second the Linux machine wrote about three times the size of the records to the disk. On that machine NATS ran alone: no checkpoints and no faultline on the same disk. Leave a reserve for them.

**Small requests need batches.** The limit is mostly the number of records, not their size: the Linux machine confirmed at most 5 139 records per second of 131 bytes and 3 423 of 27 KB. Only very large writes are slower: a flush of 1 MiB took p50 5 ms there. 2 000 requests per second with one span each need a flush of about 0.25 ms; at 1 ms more than half of them are refused with `RESOURCE_EXHAUSTED` (both simulated), and nothing confirmed is lost. Turn on the batch processor of the SDK or send through a Collector, in batches of 512 spans or more.

### Memory of `all`

The process refuses to start (code 2) when its worst case does not fit 0.85 × `GOMEMLIMIT` (1 632 MiB by default); the refusal is one line: the smallest `GOMEMLIMIT` that would fit, then every contribution in MiB with the variables that make it smaller. In a container smaller than that value the line also asks for more container memory. If `GOMEMLIMIT` is not set and follows the container memory, the line names the smallest container memory instead. Where one variable alone sets the size, the line gives the largest value that fits with everything else unchanged, sizes in whole MiB (`lower OTLP_HTTP_MAX_CONNECTIONS to 51`), or says `not enough alone` or `already at its lowest value`; `empty` means set to an empty string, `fixed` that no variable changes this part. The parts of `all` are OTLP requests, pairing, graph and traffic (sketch arena 2 Mi entries), API responses, feed credit and pull, records waiting for PubAck, `Apply`, snapshots, OTLP gRPC connections (4, the flood of refused requests measured on them included), OTLP/HTTP connections (4), NATS connections, checkpoint, token directory (two snapshots of 1 024 grants) and admission tokens. `TestTheAllDefaultsKeepTheHeadroomFloorThatALargerArenaSpends` keeps at least 36 MiB of headroom at the defaults, the room self-tracing (`SELF_TRACING_ENDPOINT`) and the next ingest slices take theirs from. An `ingester` at its defaults (64 gRPC and 64 HTTP connections) has a worst case of 712.7 MiB and fits the same `GOMEMLIMIT`; its smallest one is 839 MiB. Limits of OTLP ingest: [OTLP ingest limits](#otlp-ingest-limits).

Raising `SKETCH_MAX_ENTRIES` or `PAIRING_MAX_PENDING` needs a larger `GOMEMLIMIT` (and the pod memory limit with it). A subject (a service or an edge) takes arena entries in proportion to its call rate: about 700 at 4 calls/s, 2 082 at 16 calls/s and 3 584 at saturation (64 calls/s and above: 7 live windows of a 512-entry block). The 2 Mi arena holds about 2 900 subjects at 4 calls/s and about 585 at saturation without losing a sample; beyond that it merges the lowest buckets, which makes percentiles read too high, the median first (`sketch.collapsed_adds` in `pipeline.stats`), and then drops samples (`sketch.dropped_samples`); `windows.sketch_budget_exhausted` reports both. The graph limits (10 000 services, 50 000 edges) are not an arena size: at saturation they need about 1.6 GiB of arena. Step 11 sizes the processor arena from the measured entries per subject. A worst checkpoint image of about 3 360 MiB or more is refused, because its upload and check would take 120 s, as long as NATS remembers a repeated message: `faultline provision` and the start of the processor then fail with `worst upload and verify cycle … is not under the 2m0s dedup window`. No single variable reaches that; several large ones together do, for example `SKETCH_MAX_ENTRIES=268435456` with `PAIRING_MAX_PENDING=700000`. Lower `SKETCH_MAX_ENTRIES`, `PAIRING_MAX_PENDING`, `TOMBSTONE_MAX` or `MAX_SERIES`. The hint printed for a wrong `SKETCH_MAX_ENTRIES` names the processor default 8388608, not the `all` default 2097152 (known).

### Profiles

`PPROF_ADDR` opens a port for the Go profiler in `all`, `ingester` and `processor`. It is empty by default and the port is then closed. The skeleton sets it to `127.0.0.1:6060`: only programs inside the pod and `kubectl port-forward` reach it, and the Service does not publish it.

```sh
kubectl --context kind-faultline-demo -n faultline port-forward deployment/faultline 6060:6060
```

It holds the terminal. When it prints `Forwarding from 127.0.0.1:6060`, run one of these in another terminal:

```sh
go tool pprof -http=: 'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'   # what uses the CPU
go tool pprof -http=: 'http://127.0.0.1:6060/debug/pprof/heap'                 # what holds the memory
curl -s 'http://127.0.0.1:6060/debug/pprof/goroutine?debug=2'                  # what every goroutine does
curl -sSD - -o trace.out 'http://127.0.0.1:6060/debug/pprof/trace?seconds=5'     # what ran when
go tool trace trace.out
```

- The port opens first and closes last, so a start that waits for NATS or the lease can be looked at too.
- One request runs at a time. Any other gets `503` with `another profile is running`, and the first goes on.
- A profile runs for the `seconds` you ask for, 300 at most, until the client leaves or the program stops. A larger number, zero, a negative one, text or a request with a body gets `400` with the reason.
- A stop ends it at once: the client gets the CPU profile or the trace recorded so far, and `500` for any other profile asked for with `seconds`. The stop waits 0.2 s for that. On a busy node a CPU profile may not be ready in time, and a client that is behind in reading does not get the rest: its download breaks off and the log has Warn `lifecycle.forced_stop{layer=pprof}`.
- A trace is recorded in memory first and sent when it ended. It ends at 32 MiB even if its time is not over; the answer then has the header `X-Trace-Cut` (`curl -D -` prints it), and the file opens as usual. If events come so fast that even the 16 MiB kept for the last of them are not enough, the answer is `500` and asks for fewer seconds.
- The client has 10 s to take a finished trace. A slower one gets a file that breaks off (`curl` reports it), and the next request is served.
- The command line and the symbol table are not served, and the block and mutex profiles are empty: the program does not record them.
- Profiles are not part of the memory budget, they use the 15 % of `GOMEMLIMIT` that the budget leaves free (about 245 MiB in the skeleton). A trace holds about 50 MiB, whatever the load and the client do. `goroutine?debug=2` may take a buffer of up to 64 MiB and, while it grows, the smaller ones before it. The others grow with the number of different stacks, not with time or with the client.

### Settings that depend on each other

- The `STREAM_DUPLICATE_WINDOW` of a role must not be longer than the one `faultline provision` runs with. A role only checks the dedup window of the streams at start and waits in `waiting_streams` until it is long enough; `provision` sets its own window, so a longer one on a role is a wait that never ends (visible as `still_waiting{state=waiting_streams}`).
- `OTLP_TLS_CERT_FILE` and `OTLP_TLS_KEY_FILE` (PEM, a pair: one without the other exits 2) turn TLS on for both OTLP ports, gRPC 4317 and HTTP 4318. Both then speak TLS 1.3 only: plaintext and TLS 1.2 are closed. 4317 speaks HTTP/2 only (ALPN `h2`): a client that offers no ALPN is closed, and `GRPC_ENFORCE_ALPN_ENABLED` does not switch that off, the server refuses a client without ALPN itself. 4318 speaks HTTP/1.1 only (ALPN `http/1.1`; a client without ALPN is served, one that offers only `h2` is closed). Off loopback the pair is required: a non-loopback `OTLP_GRPC_ADDR` or `OTLP_HTTP_ADDR` without it exits 2. `localhost` is not loopback (the check takes IP literals only): write `127.0.0.1` or `[::1]`. On loopback without the pair the ports stay plaintext, HTTP/2 on 4317 and HTTP/1.1 on 4318.
- `NATS_TLS_CERT_FILE` and `NATS_TLS_KEY_FILE` (PEM, a pair) give the NATS client certificate for a server with `verify: true`. `NATS_TLS_CA_FILE` is unchanged.
- `NATS_TLS_CA_FILE` turns TLS on for every URL, `nats://` ones too (nats.go 1.56): set it only for a server that speaks TLS, otherwise the connection fails.
- `TOKENS_API_PREFIX` and `NATS_INBOX_PREFIX` tell the role where its NATS account sees the token bucket API and which inbox it may subscribe to. With `NATS_CREDS_FILE` both are required for a role and for the provision Job (no defaults; `faultline tokens` needs neither); without creds they default to `$JS.API.` and `_INBOX`. `TOKENS_API_PREFIX` is `$JS.TOKENS.` for the users of the account `APP` (the bucket lives in the account `TOKENS` and is imported under that prefix) and `$JS.API.` for the `tokens` user; any other value exits 2 with `want $JS.API. or $JS.TOKENS.`. The generator prints both for every user; take the values from there (`_INBOX.<user>`). A `NATS_INBOX_PREFIX` the creds do not allow exits 2 with Error `nats.inbox_prefix_denied{prefix, hint}`, for a role and for the provision Job. In a shell quote the prefix with single quotes, `TOKENS_API_PREFIX='$JS.TOKENS.'`: unquoted, `$JS` is expanded to an empty string and sourcing the generator's env lines gives `.TOKENS.`. In YAML write it as a quoted plain string, `value: "$JS.TOKENS."` (YAML does not expand `$`).
- At the start every NATS link (`publish`, `feed`, `control`) publishes to each write subject of the token bucket and expects the server to deny it. The first link that is not denied (code 2) or that gets no answer (code 1) stops the start. The probe always enforces: a start that still sets `NATS_WRITE_PROBE` is refused with code 2, so remove the variable.
- New accounts start empty. `hack/natsaccounts` writes nothing and exits 1 when the directory already holds `nats-accounts.conf` or a `.creds` file. Accounts issued into another directory are other accounts: NATS started with them does not show the journal, the checkpoints and the tokens of the previous ones, which stay on its volume. Put the previous `nats-accounts.conf` and creds back and restart NATS to see them again.
- `all` defaults `TOMBSTONE_TTL` to 15 s. Setting `PAIRING_TTL` above 15 s needs `TOMBSTONE_TTL` ≥ `PAIRING_TTL`, otherwise the start fails with code 2.

### Upgrading from the image before the `all` defaults changed

A checkpoint written by `all` with the earlier defaults (`TOMBSTONE_TTL=1m`, `SKETCH_MAX_ENTRIES=8388608`) does not restore with the new ones: the start logs Error `checkpoint.restore_failed` with a hint. The hint first says to put both values back; that keeps the graph, but the 8 Mi arena does not fit the default `GOMEMLIMIT`, so it also needs a larger one (the refusal names the smallest that fits). Without that memory set the hinted `CHECKPOINT_RECOVERY=discard:p0:…` once, let the pod start with an empty graph, then remove the variable.

### Upgrading to the checkpoint format version 2

The processor writes checkpoints of version 2 and still reads version 1: the graph is kept and the edges age from the first batch after the upgrade. The largest checkpoint has grown, so the buckets `OBJ_checkpoints_p<n>` grow with it:

- The roles only check the topology. Run `faultline provision` from the new image first (the skeleton's provision Job does); without it the processor stays in `waiting_streams` with Warn `nats.streams_not_ready`, whose hint names the command. An older image accepts the larger buckets.

The smallest `API_RESPONSE_BUDGET` at the default graph limits is now 258002560 (it was 257762560); a smaller value exits with code 2.

### Rolling back from the checkpoint format version 2

An older image does not read version 2: it logs Error `checkpoint.restore_failed` and exits with code 1, and so does an old replica that takes the lease after a new one wrote a checkpoint. The checkpoint stays intact. First return the new image: it restores the whole graph. Only if the old image has to stay, set the hinted `CHECKPOINT_RECOVERY=discard:p0:…` once: the graph starts empty.

### Upgrading: 4318 on by default

`all` and `ingester` now also listen for OTLP/HTTP, on `127.0.0.1:4318` unless `OTLP_HTTP_ADDR` says otherwise. To keep the port closed set the variable to an empty string, `OTLP_HTTP_ADDR=""`: the listener, its memory budget and the groups `http_connections` and `otlp_http` of `pipeline.stats` are then absent. If something else on the host already holds 4318 (a local Collector), the start fails with code 1; move one of the two or switch the port off. In the skeleton 4318 listens on `0.0.0.0` with the same key pair as 4317.

## OTLP ingest limits

One ingester instance (`all` or `ingester`) admits at most 10 requests at a time (request slots), spends at most `INGEST_MAX_REQUESTS_PER_SEC` requests per second and keeps at most `OTLP_GRPC_MAX_CONNECTIONS` gRPC and `OTLP_HTTP_MAX_CONNECTIONS` HTTP connections open. The slots, the shares and the rate are common to both ports, the connections are counted per port. The slot, the share and the rate are decided after the token is accepted and before the body is decoded; a refused request gets `RESOURCE_EXHAUSTED` with `RetryInfo` 1 s on 4317, `429` with `Retry-After: 1` on 4318, and holds no memory. What 4318 accepts and answers: [OTLP/HTTP on 4318](#otlphttp-on-4318).

| Variable | Default | Range | Why |
|---|---|---|---|
| `INGEST_MAX_REQUESTS_PER_SEC` | 2 000 | 1 … 100 000 | caps the NATS dedup map: ≤ 2 000 × 300 × 153 B ≈ 92 MB per NATS replica for each ingester instance; one token spends at most `R / n` of it (`n` as in Rate below) |
| `OTLP_GRPC_MAX_CONNECTIONS` | `ingester` 64, `all` 4 | 1 … 1 024 | each connection and the flood of refused requests on it is part of the memory budget: `L × (80 KiB + 2 MiB) + 12 MiB` (20.3 MiB at 4, 145.0 MiB at 64); the start fails (code 2) when the budget does not fit |
| `OTLP_HTTP_MAX_CONNECTIONS` | `ingester` 64, `all` 4 | 1 … 1 024 | part of the memory budget as well: `L × 80 KiB + 2 × L × 423.0 KiB` (3.6 MiB at 4, 57.9 MiB at 64), the second term for the open connections and as many evicted ones that are not released yet: the TLS buffers at their full capacity, the server name, the parsed header or client hello and the pooled buffers of each; with the other defaults and `GOMEMLIMIT` 1 632 MiB an `ingester` takes up to 809 and `all` up to 51, an `ingester` with 1 024 needs 1 860 MiB; not checked when `OTLP_HTTP_ADDR` is empty |

`GOMEMLIMIT` of `all` is 1 632 MiB (the default and the skeleton). An `ingester` at its defaults fits it too; with more connections its refusal names the value of `OTLP_HTTP_MAX_CONNECTIONS` or `OTLP_GRPC_MAX_CONNECTIONS` that fits and the memory that would fit as it is.

### What a token is guaranteed

- **Slots.** A token holds at most `share = max(2, ⌈10 / waiting tokens⌉)` slots. `waiting tokens` are the tokens with a slot or a request in the last 10 s, and the tokens refused for `share` or `slots` in the last 60 s (`WaitingTokenWindow`: the 15 s slot hold limit plus the longest Collector retry pause, 45 s). A token refused once therefore keeps the share of the others reduced for up to 60 s, even if it never comes back. `active_tokens` in `pipeline.stats` counts these entries; a token leaves it when it holds no slot, has been quiet for 10 s and its 60 s wait is over.
- **Rate.** The per-token bucket refills at `R / n` per second, where `n` is the number of tokens with a slot or a request in the last 10 s; a token kept in `active_tokens` only by its 60 s wait (refused for `share` or `slots`, then quiet for 10 s) does not count, so `n ≤ active_tokens` and a token gets at least `R / active_tokens`. The instance bucket refills at `R`. A refused request spends nothing. `n` itself is not in `pipeline.stats`.
- **Many tokens.** The minimum share is 2, so 5 tokens that each hold 2 slots fill all 10 and a 6th is refused with `slots` until one of them releases; if their bodies stall, only the 15 s hold limit frees them. With more than a few busy tokens per instance, add ingester replicas.
- **Slow body.** A slot is held for at most 15 s from the moment it is taken until the body is decoded; then the request is cancelled and the client sees `CANCELLED` on 4317, `503` on 4318 (both retryable). On 4317 its text is only `context canceled`; the cause is in Warn `otlp.export.too_slow` alone. On 4317 the connection and the other streams on it stay up, on 4318 the connection closes after the answer. `AcceptBatch` adds at most `PUBLISH_TIMEOUT` (2 s) after that.
- **Body size against round trip.** Before a slot is taken a stream is held to a 64 KiB window; while the body is decoded the window grows to the message size, bounded by the 40 MiB connection window. A body that is not delivered in 15 s is cancelled, and a retry does not help: a 4 MiB body needs one round trip (the window update after the first 64 KiB) and the answer one more, also with 10 such bodies on one connection. Measured on loopback with only the server's writes delayed (no bandwidth limit, no TCP slow start): one 4 MiB export takes 2.0 s at a 1 s round trip and 4.0 s at 2 s. So the 15 s hold limit cuts a 4 MiB body at a round trip of about 15 s, and the default Collector exporter timeout of 5 s cuts the whole call earlier, at about 2.5 s. On a slow link the transfer time of the body adds to this: 4 MiB at 10 Mbit/s is about 3.4 s.
- **Connections.** When the limit is reached, a new connection evicts, in this order: a connection that never authenticated (the oldest); a connection whose mark lapsed (no authenticated request in flight and 10 s gone since the last answer to one; the one idle longest goes first); a fresh connection of the token that holds the most of them, if it holds more than `connShare = max(1, ⌊L / (T + 1)⌋)` (`T` is the number of tokens with a fresh mark; on a tie the token whose earliest fresh connection is younger yields). Of that token an idle connection goes before one with a request in flight; among the idle ones the one that fell quiet first, then the one accepted first; among the busy ones the one accepted first. An authenticated request in flight therefore keeps its connection from lapsing, however long it takes; a rejected request does not. If there is nobody to evict the new connection is closed and the client retries with its own backoff. Each port applies this to its own connections and its own limit `L`. A token always keeps at least `⌊L / (T + 1)⌋` connections open; **which replica's** connection is dropped rotates, so no replica of a token is safe. At two tokens and `all` (L = 4) that is one connection per token on each port.
- **Replicas of one token.** Keep the replicas per token at or below `⌊L / (T + 1)⌋`; with more, either give each Collector replica its own token or put a Collector-gateway in front. With more than 4 Collectors in front of `all` use a Collector-gateway: `all` has 4 connections.
- **Connection flood.** A client that needs `t_first` (the delay before its first accepted stream, 20 ms in the measurement) is not admitted when new connections arrive faster than `λ_max = L / t_first`: 200 connections/s for `all` (L = 4), 3 200 for `ingester` (L = 64).

### Refusals with `RESOURCE_EXHAUSTED`

What you see: Warn `otlp.admission.rejected{reason, token_id, peer, suppressed_requests}` and, for `share` and `slots`, `top_holder_id` and `top_holder_held`. One line per `reason` per 10 s; `suppressed_requests` counts the others. The same run in `pipeline.stats`: `admission{in_use, active_tokens, admitted, rejected{share, slots, rate}, too_slow}`. A stream-full refusal of the journal is another event, Warn `otlp.export.overloaded` (see Alerts above).

| `reason` | Meaning | What to do |
|---|---|---|
| `share` | the token holds its share of the 10 slots (`token_id`) while others wait | normal for a chatty client; it retries after 2.5–7.5 s (Collector backoff). If `active_tokens` is high and `rejected.share` keeps growing at `in_use` below 10, a token refused earlier holds the share of the others for up to 60 s |
| `slots` | all 10 slots are held; `top_holder_id` holds `top_holder_held` of them | a slow body: look for Warn `otlp.export.too_slow{token_id, peer, suppressed_requests}` and `too_slow` in `pipeline.stats`; the holder is cut after 15 s. A holder with fast bodies means the instance is too small: add ingester replicas |
| `rate` | the token bucket (`R / n`, `n ≤ active_tokens`, see Rate above) or the instance bucket (`R`) is empty; the log and `pipeline.stats` count both as `rate` and do not tell them apart, and `n` is not in `pipeline.stats` (judge by the instance-wide rate, `admitted` per second against `R`: near `R` means the instance bucket, far below `R` means the token in the Warn's `token_id` spent its own bucket) | one SDK sending single-span requests: have it batch, or put a Collector in front. Many tokens each at their share: raise `INGEST_MAX_REQUESTS_PER_SEC` (and size NATS by the dedup map above) or add replicas. A rate refusal does not mark the token as waiting |

Numbers to look at: `admission.in_use` against 10, `admission.active_tokens`, the three `rejected` counters, `too_slow`. No refusal of this table loses data: each is retryable and happens before the body is decoded. One `RESOURCE_EXHAUSTED` is final: a body over 4 MiB before or after decompression has no `RetryInfo`, the client drops it. So is `INTERNAL` for a broken gzip body, a body that is not an export request or a second message in one call. 4317 logs all of them as Warn `otlp.export.decode_rejected{reason, error, suppressed_requests}`, one line per 10 s, and counts each in `ingest.undecodable_requests`; `reason` is `body_too_large`, `unreadable` (the gzip), `second_message`, `malformed`, `too_heavy` or `too_deep`, the first three also name `token_id` and `peer`. Have that sender send smaller batches (`send_batch_max_size`) or fix its exporter. `second_message` for every request of a sender means an old Envoy (versions before 1.33 are known for it): upgrade it. Only gzip is accepted: a sender with another compression, such as zstd or snappy, gets the final `UNIMPLEMENTED` before the request reaches faultline's own code, and nothing counts or logs it; only its own log shows the loss.

### `otlp.connections.refused`

What you see: Warn `otlp.connections.refused{reason, peer, open, max_connections, suppressed_connections}`, at most one per 10 s and port. A new connection was closed at accept because the limit is full. `reason` is `no_victim` when nobody could be evicted: every open connection is fresh and its token holds no more than its `connShare`. It is `unreleased` when as many evicted connections as the limit have not been released by the server yet: their handlers still run, so their memory is still in use. In `pipeline.stats` `connections{open, accepted, evicted_unauthenticated, evicted_lapsed, evicted_over_share, refused, refused_unreleased, unreleased}`; `refused` counts `no_victim`, `refused_unreleased` counts `unreleased`, and `unreleased` is the current number of evicted connections that the server still holds. `connections` counts the gRPC port, `http_connections` has the same fields for 4318.

| Counter | Meaning | What to do |
|---|---|---|
| `refused` grows, `open` equals `max_connections` | more tokens than connections (`connShare` is 1): the (L + 1)-th token waits until another mark lapses (10 s after the last answer to an authenticated request) | fewer tokens per ingester, more ingester replicas, or a larger `OTLP_GRPC_MAX_CONNECTIONS` or `OTLP_HTTP_MAX_CONNECTIONS` (the budget is checked at start) |
| `refused_unreleased` grows, `unreleased` equals `max_connections` | connections are evicted faster than their handlers end, for example under a connection flood with stalled requests | it ends by itself when the handlers do (15 s slot hold limit); if `unreleased` stays up without a flood, a handler does not end |
| `evicted_unauthenticated` grows | clients without a token, or with a refused one, open connections and are closed in favour of newcomers | normal under a connection flood; the authenticated connections within their share are not touched. If a legitimate client is stuck, compare the rate with `λ_max` |
| `evicted_lapsed` grows | connections whose mark lapsed (no authenticated request in flight, 10 s gone since the last answer to one) are replaced by newcomers | normal; an idle Collector reconnects |
| `evicted_over_share` grows | a token with more than `connShare` connections is being cut back for a newcomer: its idle connections go first, those with a request in flight last; its replicas reconnect, a request cut in flight gets `UNAVAILABLE` on 4317 or a closed connection on 4318 and is retried (the journal dedups) | too many replicas per token: one token per Collector replica, or a Collector-gateway |

### OTLP/HTTP on 4318

`POST /v1/traces` with `Content-Type: application/x-protobuf`, plain or `Content-Encoding: gzip`, a body of at most 4 MiB before and after decompression, HTTP/1.1. JSON is not accepted. In a Collector this is the exporter `otlp_http` with its default encoding `proto`. The token, the slots, the shares and the rate are the ones of 4317, and an answer `200` is sent only after the journal acknowledged the spans. A refusal carries a protobuf `google.rpc.Status`; its message says what was wrong. The exception is any refusal by the HTTP server itself, for example `400`, `431` or `501`: it comes before the request reaches the handler and is not a protobuf `Status` but plain text or an empty body. A TLS handshake may take 8 KiB from the client; a longer one ends the connection.

| Status | Meaning | Retried by the client |
|---|---|---|
| `400` | over TLS, the request header is over the limit (up to 16 KiB always fits; without TLS the connection closes with no answer); the body is not an export request, is nested or weighs too much, its gzip is broken, or it ended early; parsing its spans caused a panic (Error `otlp.panic`, `kind=batch`); or the batch is larger than the whole journal | no |
| `401` with `WWW-Authenticate: Bearer` | no token or a refused one | no |
| `404`, `405` | another path than `/v1/traces`, another method than `POST` | no |
| `413` | the body is over 4 MiB, or unpacks to more | no: smaller batches |
| `415` | another content type than protobuf, another encoding than gzip | no |
| `429` with `Retry-After: 1` | `share`, `slots`, `rate`, or the stream is full: see [Refusals with `RESOURCE_EXHAUSTED`](#refusals-with-resource_exhausted) | yes |
| `503` | the journal does not answer, the body was too slow, the role is stopping; with `Retry-After: 5` the token directory is stale | yes |
| `504` | the deadline of the request expired before the journal acknowledged it; 4318 sets no deadline itself, and a journal that does not answer in `PUBLISH_TIMEOUT` is `503` | yes |
| `431` | the request header holds more than 500 values | no |
| `500` | an unexpected error, with an Error line in the log | no |
| no answer, the connection closes | without TLS, the request header is over the limit; or any other panic, with Error `otlp.panic`; the one with `kind=execute` also stops the role | yes |

`404`, `405`, `413`, `415` and the broken gzip log Warn `otlp.http.refused{reason, token_id, peer, suppressed_requests}`, one per `reason` per 10 s; `404` and `405` are answered before the token is read, so their `token_id` is empty. In `pipeline.stats`:

| Group | Counts |
|---|---|
| `otlp_http{refused{path_not_found, method_not_allowed, unsupported_media_type, unsupported_encoding, body_too_large, bad_gzip}}` | the refusals above |
| `failures{server_errors, panics, interrupted}` | both ports together: `server_errors` are lines of the HTTP server itself, failed TLS handshakes included, `panics` are handler panics (Error `otlp.panic`), `interrupted` are requests whose client went away or did not take the answer |

## Tokens

Every OTLP request needs `authorization: Bearer <ingest token>`. faultline checks it before it reads the body: no token, a wrong one, or a token of another tenant gets `UNAUTHENTICATED` (`401` on 4318); while the token directory is stale (no fresh check of the bucket for 45 s) every request gets `UNAVAILABLE` (`503` with `Retry-After: 5` on 4318) and the collector retries. The grants live in the NATS KV bucket `ingest_tokens` (stream `KV_ingest_tokens`) in the account `TOKENS`, on the claim `nats-store`, so a restart of the NATS pod keeps them. The roles reach the bucket through an import under `$JS.TOKENS.` and can read it but not write it; only the `tokens` user of the account `TOKENS` can.

The command runs under the NATS user `tokens` of the account `TOKENS`, not in the faultline pod (whose users cannot write the bucket): `hack/faultline-tokens.sh <args>` creates a pod from `faultline:dev` with the Secret `faultline-tokens-creds` (mode 0400, readable through `fsGroup` 65532) that only runs `/faultline idle` (`restartPolicy: Never`, `activeDeadlineSeconds: 300`), waits until it is Ready, runs `/faultline tokens <args>` in it with `kubectl exec` and deletes the pod on any exit. stdout and stderr of the command stay apart and nothing of it reaches the container log; the script exits with the code of `faultline tokens` (2 for a wrong command line). The pod sets `NATS_URL` and `NATS_CREDS_FILE` only: `tokens` needs neither prefix, `TENANT` defaults to `default` and `STREAM_REPLICAS` to 1 (`TestTheTokensPodNeedsOnlyTheURLAndTheCreds`). The Secrets come from `make demo-1` (`tmp/demo/accounts`):

```sh
hack/faultline-tokens.sh init
(
  set -euo pipefail
  token="$(hack/faultline-tokens.sh issue --tenant default --stdout)"
  printf '%s' "$token" |
    kubectl --context kind-faultline-demo -n otel-demo create secret generic ingest-token --from-file=token=/dev/stdin --dry-run=client -o yaml |
    kubectl --context kind-faultline-demo apply --server-side --field-manager=demo-1 --force-conflicts -f -
)
hack/faultline-tokens.sh list
hack/faultline-tokens.sh revoke <id>
```

- `init` creates the bucket or reconciles its config and prints `token bucket ready, grants: N`; if the bucket holds entries that are no valid grant, the line ends with the same note as in `list`. Ingesters wait in `waiting_tokens` until it exists, in any order with `init`.
- `issue [--tenant <tenant>] (--output-file <path> | --stdout)`: `--tenant` wins over `TENANT` (default `default`). The id goes to stderr first (`issuing ingest token <id> for tenant <tenant>`), then the token once to stdout or to a new file with mode 0600. Without `-t` stdout is a pipe, so `issue` with neither flag refuses with code 2; `--stdout` into a file others can read is refused too, but through `kubectl exec` that check runs in the pod and does not see a redirect on your machine: put the token straight into the Secret as above, never into a file or the terminal. `$(…)` drops the line break `issue` ends the token with, and the subshell stops before the Secret when `issue` fails, so a failed issue never writes an empty token over the live one. The field manager is the one of `make demo-1`, which owns `data.token` after its first run; that Secret has no `ingest-token-id`, so the next `make demo-1` revokes this token with the other stale ones. Every ingester accepts the token within 22 s while NATS is reachable.
- `list` prints `id`, tenant and issue time (RFC 3339), tab-separated; never a secret or a digest. If the bucket holds entries that are no valid grant, stderr then says `invalid token entries: N (…)` with up to ten names, and the exit code stays 0. An entry whose key is no token id is shown only as `a key of N bytes that is no token id`, because it could be a whole token stored as a key by mistake; `nats --creds tmp/demo/accounts/tokens.creds kv ls ingest_tokens` prints the keys as they are (port-forward as in [Tokens / recreate the bucket](#tokens--recreate-the-bucket)).
- `revoke <id>`: every ingester refuses the token within 22 s while NATS is reachable, within 45 s when it is not (49 s when the ingester is cut off from the KV leader).
- Exit codes: 0 done, 1 failed (`faultline tokens: <error>` and a hint line on stderr), 2 a wrong command line or environment. `-h` or `--help`, alone, after an action or after the id of `revoke`, prints the usage on stdout and exits 0.

**Rotation.** `issue` a new token, wait at least 30 s, switch the client (update its Secret and restart it: the collector reads `INGEST_TOKEN` only at start), then `revoke` the old one. `make demo-1` does exactly this on every run for the tenant `default` and then revokes all other tokens of that tenant, keeping only the one whose id is in the Secret's annotation `ingest-token-id`; so a run that failed half way, or a revoke that failed, is cleaned up by the next run.

**When `issue` cannot tell what happened** (a write whose outcome is unknown, a token that was gone right after its acknowledged write, or a token that could not be shown or revoked), it exits 1 with `the token may be live: run faultline tokens revoke <id>, then faultline tokens list`. That `revoke`, and any second `revoke` of the same id, may itself exit 1 with `unknown or already revoked ingest token id`: the key is already gone (never written, or removed by the compensation), and a revoke cannot tell the two apart. The id missing from `list` is the answer: nothing accepts that token after 22 s.

**The bucket is not backed up.** Never restore it, or the NATS volume, from a backup or a snapshot: a restore brings back revoked tokens. A lost bucket is recreated and every token issued again (below).

**Alerts** ([self-alerts](#self-alerts) about the tokens and the rights of the role). `unknown` on an `auth.*` alert means that the check it rests on has not been answered for 45 s, or never, or that its answer was refused because the bucket config drifted (`auth.token_bucket_drift` is raised then). `auth.tokens.config_age_seconds` and `auth.tokens.state_age_seconds` say how long, and are missing when there was no answer at all. There is one more case: after `auth.token_sequence_regressed` the checks are answered and nothing drifted, but the directory stays stale until the bucket is recreated, so `auth.token_mass_revoke` prints `unknown`. `unknown` on `nats.write_not_denied` or `nats.write_probe_stale` means that the last probe of some link has no answer yet, or that the `control` connection has had no answer for 60 s. A probe runs every 10 minutes and after each reconnect, so an `ok` there can rest on a probe up to 10 minutes old.

| Alert | What it means | What to do |
|---|---|---|
| `auth.token_directory_stale` | no fresh check of the bucket for 45 s: every request gets `UNAVAILABLE`, on 4318 `503` | Warn `tokens.check_failed{reason=drifted}` in the log: a field that lets grants in or hides them (`Subjects`, `Sources`, `MaxAge`, `MaxMsgs`, `MaxBytes`, …) differs from the reference, run `faultline tokens init`, and if it reports a recreate, [Tokens / recreate the bucket](#tokens--recreate-the-bucket); any other `reason`: NATS and the KV group leader |
| `auth.token_bucket_drift` | the bucket config differs from the reference; Error `tokens.bucket_drift` lists the fields that differed when the drift began; a field that drifts later and stops the refresh is named by Warn `tokens.check_failed{reason=drifted}`. At a start that such a field refuses there is no `tokens.bucket_drift`: the only Error is `lifecycle.start_failed` with the fields in it, or it is a Warn with `followup=true` when another component had already failed and has the Error. Warn `tokens.bucket_config_differs` before it lists every field that differs, also when the start is refused because the bucket holds too many keys: `lifecycle.start_failed` then names only the number of keys. A write-contract field (`NoAck`, `Discard`, `Duplicates`, `RePublish`, `AllowRollup`, …): ingest goes on. A field that decides which tokens exist (`Subjects`, `Sources`, `Retention`, `MaxAge`, …): the list is not refreshed, and after 45 s `auth.token_directory_stale` joins. Placement fields (`Replicas`, `Storage`, `DenyDelete`, …) raise no alert, only the same Warn `tokens.bucket_config_differs` at the first load | `faultline tokens init` |
| `auth.token_revoke_blocked` | the bucket denies purge or is sealed: `revoke` cannot work | [Tokens / recreate the bucket](#tokens--recreate-the-bucket), in a maintenance window |
| `auth.token_sequence_regressed` | the bucket went back in time within its epoch (a restore): the directory stays stale until the bucket is recreated | [Tokens / recreate the bucket](#tokens--recreate-the-bucket), now |
| `auth.token_epoch_changed` | the bucket was recreated; held for an hour | if you did not recreate it: [Tokens / recreate the bucket](#tokens--recreate-the-bucket) |
| `auth.token_mass_revoke` | between two reads more than half of the grants and more than 16 vanished, or at least two vanished and the bucket is left empty (a purge); held for an hour | who purged it; `faultline tokens list` |
| `nats.write_not_denied` | the background re-probe found a link of the role that may write the token bucket or the streams of the role (the creds were replaced or their permissions changed after the start) | put back the creds issued together with the `nats-accounts.conf` NATS runs with and restart the role; issue new accounts only when the issued rights are wrong, they start empty (see [Settings that depend on each other](#settings-that-depend-on-each-other)); the log line `nats.write_not_denied` names the link and the subjects |
| `nats.write_probe_stale` | the last 3 probes of a link in a row got no answer for some subject or failed (a probe runs every 10 minutes and after each reconnect, so about 30 minutes): the write guard is not being checked | the user needs publish on `$SYS.REQ.USER.INFO` and a subscription on its own inbox; if the permissions are right, put back the creds issued together with the `nats-accounts.conf` NATS runs with (new accounts start empty); a pod restart repeats the probe |

**Known limits until the slices 3b-2 and 3b-4c.** The tokens protect ingest fully only together with them:

- The bearer token is protected only when `OTLP_TLS_CERT_FILE`/`OTLP_TLS_KEY_FILE` are set (the demo sets them); on loopback without them it travels in plaintext HTTP/2. Writes to the bucket are denied to the roles by the accounts and checked by the write probe.
- Warn `otlp.auth.rejected` and Warn `tokens.check_failed` are a sample: one Warn per reason per 10 s for all peers together, with `suppressed_requests` / `suppressed`; `peer` and `token_id` in it are an example, not the list. Warn `tokens.slow_reread{took_seconds, budget_seconds, suppressed}`, a read of the token list that took more than half of its time limit, is held back the same way, and Info `tokens.check_recovered` gives under `suppressed` how many lines of each reason were left out since. The counters (`auth` in `pipeline.stats`) are exact.
- Warn `tokens.invalid_entries_changed{was, invalid, entries}` comes when the number of invalid entries in the bucket changes, also at the first load, with up to ten names. If one entry is repaired and another breaks between two reads, the number is the same and nothing is written. The number is `auth.tokens.invalid_entries` in `pipeline.stats`; `faultline tokens list` names the entries.
- A token shown on stdout ends on a signal even into a stalled pipe or a terminal stopped with Ctrl-S: the token is revoked and the command exits 1. `list` and the notes on stderr have no such limit: into a stalled pipe or a stopped terminal they wait, and only SIGKILL ends them (no grant is at stake).

### Tokens / recreate the bucket

Hints of `faultline` and `faultline tokens` name this section. Follow it on `ErrNeedsRecreate`, `ErrIrreversible`, the alerts `auth.token_sequence_regressed` and `auth.token_epoch_changed` (when you did not recreate the bucket), and whenever the bucket or the NATS volume was restored from a backup:

1. Do not restart the ingesters until `faultline tokens init` in step 4 has run: a stale directory answers `UNAVAILABLE` and the collectors retry, while a new process would take the restored state as the first epoch.
2. If the cause is only `DenyPurge` or `Sealed` and no token is compromised, ingest works: recreate in a maintenance window.
3. `faultline tokens list`: save the tenants and the ids.
4. With the account of `faultline tokens` (only it may delete this stream; in the dev skeleton it is the `tokens` user of the account `TOKENS`: `nats --creds tmp/demo/accounts/tokens.creds`): `nats stream rm KV_ingest_tokens`, then `faultline tokens init`, `faultline tokens issue` for each tenant, and update the collectors' Secrets. In kind: `kubectl --context kind-faultline-demo -n faultline port-forward svc/nats 4222:4222 &` and `nats -s nats://127.0.0.1:4222 --creds tmp/demo/accounts/tokens.creds stream rm KV_ingest_tokens -f`; `make demo-1` then issues the demo token again.
5. Until their Secrets are updated, collectors with the old tokens get `UNAUTHENTICATED` and lose spans: hence the maintenance window.

## Clean up

```sh
make demo-down
```
