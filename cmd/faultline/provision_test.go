package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	provisionArg        = "provision"
	provisionerInstance = "provisioner"
	fakeUserJWT         = "a.b.c"
	credsTemplate       = "-----BEGIN NATS USER JWT-----\n%s\n------END NATS USER JWT------\n\n" +
		"-----BEGIN USER NKEY SEED-----\n%s\n------END USER NKEY SEED------\n"
	cannotCreateStreams   = "these creds cannot create streams — use the provisioner creds"
	roleCredsDeadline     = time.Second
	provisionRounds       = 10
	provisionsPerRound    = 2
	topologyDriftEvent    = "nats.topology_drift"
	runbookSection        = "runbook streams: changing partitions or replicas"
	objectStreamP0        = "OBJ_checkpoints_p0"
	spansStreamP0         = "SPANS_P0"
	configVersionKey      = "config_version"
	leaseStream           = "KV_leases"
	shrunkStreamBytes     = 512 << 20
	shortStreamWindow     = time.Minute
	longStreamWindow      = 10 * time.Minute
	shortObjectWindow     = 30 * time.Second
	shortObjectBytes      = 64 << 20
	oversizedObjectBytes  = 4 << 30
	shortLeaseTTL         = 10 * time.Second
	longLeaseTTL          = time.Minute
	largerStreamBytes     = "3GiB"
	longerStreamWindow    = "10m"
	largerGraph           = "11000"
	provisionedPartitions = 3
	unknownExit           = 1
	spansSubjectP0        = "spans.p0"
	heldRecordBytes       = 512 << 10
	heldRecords           = 24
	shrunkBelowHeldBytes  = 8 << 20
	objectChunkSubjectP0  = "$O.checkpoints_p0.C.held"
	driftExit             = 2
	timedOutEvent         = "provision.timed_out"
	probeOutlivedBudget   = natsjs.ProbeBudget / 2
)

func streamWriteDeny() []string {
	return []string{
		"$JS.API.STREAM.CREATE.>",
		"$JS.API.STREAM.UPDATE.>",
		"$JS.API.STREAM.DELETE.>",
	}
}

type roleCredsAuth struct{}

func (roleCredsAuth) Check(client server.ClientAuthentication) bool {
	name := client.GetOpts().Name
	var deny []string
	if strings.HasPrefix(name, testInstance+"-") {
		deny = append(tokens.RoleDeny(), streamWriteDeny()...)
	}
	client.RegisterUser(&server.User{
		Username: name,
		Permissions: &server.Permissions{
			Publish: &server.SubjectPermission{
				Deny: deny,
			},
		},
	})
	return true
}

func startRoleAuth(t *testing.T) *natsjstest.Cluster {
	t.Helper()
	return natsjstest.Start(t, singleNATSNode, func(options *server.Options) {
		options.CustomClientAuthentication = roleCredsAuth{}
	})
}

func writeCreds(t *testing.T) string {
	t.Helper()
	user, err := nkeys.CreateUser()
	if err != nil {
		t.Fatalf("create a user key: %v", err)
	}
	seed, err := user.Seed()
	if err != nil {
		t.Fatalf("user seed: %v", err)
	}
	path := filepath.Join(t.TempDir(), credsFileName)
	if err := os.WriteFile(path, fmt.Appendf(nil, credsTemplate, fakeUserJWT, seed), credsFileMode); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	return path
}

func credsValues(t *testing.T, url, instance string, extra map[string]string) map[string]string {
	t.Helper()
	values := processorEnvironment(t, extra)
	values[envNATSURL] = url
	values[envInstance] = instance
	values[envNATSCredsFile] = writeCreds(t)
	values[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(commandProcessor)
	values[envDirectoryAPIPrefix] = string(natsjs.LocalAPIPrefix)
	return values
}

type provisionRun struct {
	Code    int
	Stderr  string
	Elapsed time.Duration
}

func provisionWithValues(values map[string]string) provisionRun {
	var stderr bytes.Buffer
	began := time.Now()
	code := realMain(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   &stderr,
		Hostname: podHostname,
	})
	return provisionRun{
		Code:    code,
		Stderr:  stderr.String(),
		Elapsed: time.Since(began),
	}
}

func provisioned(t *testing.T, values map[string]string) {
	t.Helper()
	if got := provisionWithValues(values); got.Code != exitOK {
		t.Fatalf("provision = %d, want %d:\n%s", got.Code, exitOK, got.Stderr)
	}
}

func provisionerValues(t *testing.T, url string, extra map[string]string) map[string]string {
	t.Helper()
	return credsValues(t, url, provisionerInstance, extra)
}

func editStream(t *testing.T, url, name string, change func(*jetstream.StreamConfig)) {
	t.Helper()
	js := natsjstest.JetStream(t, url)
	stream, err := js.Stream(t.Context(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	config := stream.CachedInfo().Config
	change(&config)
	if _, err := js.UpdateStream(t.Context(), config); err != nil {
		t.Fatalf("update %s: %v", name, err)
	}
}

func dropStream(t *testing.T, url, name string) {
	t.Helper()
	if err := natsjstest.JetStream(t, url).DeleteStream(t.Context(), name); err != nil {
		t.Fatalf("delete %s: %v", name, err)
	}
}

func streamConfig(t *testing.T, url, name string) jetstream.StreamConfig {
	t.Helper()
	stream, err := natsjstest.JetStream(t, url).Stream(t.Context(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	return stream.CachedInfo().Config
}

type strictView struct {
	Blocking        []natsjs.Drift
	Notes           []natsjs.Drift
	CheckpointNotes []natsjs.Drift
	LeaseNotes      []natsjs.Drift
}

func strictlyVerified(t *testing.T, values map[string]string) strictView {
	t.Helper()
	setup, err := loadProcessor(processOf(values))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	conn := dialTest(t, values[envNATSURL])
	verified, err := conn.VerifyTopology(t.Context(), setup.Partition.Streams, natsjs.VerifyProvisioned)
	if err != nil {
		t.Errorf("VerifyTopology: %v", err)
	}
	stores := checkpointOptions(&setup.Partition, 1)
	stores.Mode = natsjs.VerifyProvisioned
	stores.Clock = clock.System{}
	store, checkpointNotes, err := checkpoint.Open(t.Context(), conn, natsjstest.Held{}, stores)
	if err != nil || store == nil {
		t.Errorf("provisioned checkpoint.Open: %v", err)
	}
	leases := leaseOptions(&setup.Partition, testLogger(&logBuffer{}))
	leases.Mode = natsjs.VerifyProvisioned
	leases.Clock = clock.System{}
	held, leaseNotes, err := lease.Acquire(t.Context(), conn, leases)
	if err != nil || held == nil {
		t.Errorf("provisioned lease.Acquire: %v", err)
	}
	return strictView{
		Blocking:        verified.Blocking,
		Notes:           verified.Notes,
		CheckpointNotes: checkpointNotes,
		LeaseNotes:      leaseNotes,
	}
}

func TestProvisionWithRoleCredsExitsWithTwo(t *testing.T) {
	cluster := startRoleAuth(t)
	url := cluster.URLs()[0]

	finished := make(chan provisionRun, 1)
	go func() {
		finished <- provisionWithValues(credsValues(t, url, testInstance, nil))
	}()
	var got provisionRun
	select {
	case got = <-finished:
	case <-time.After(roleExitDeadline):
		t.Fatalf("provision with role creds still runs after %s", roleExitDeadline)
	}

	if got.Code != exitConfig || !strings.Contains(got.Stderr, cannotCreateStreams) {
		t.Fatalf("provision with role creds = %d, want %d naming %q:\n%s", got.Code, exitConfig, cannotCreateStreams,
			got.Stderr)
	}
	if got.Elapsed >= roleCredsDeadline {
		t.Errorf("provision took %s, want under %s", got.Elapsed, roleCredsDeadline)
	}
	names := natsjstest.JetStream(t, url).StreamNames(t.Context())
	var created []string
	for name := range names.Name() {
		created = append(created, name)
	}
	assertDiff(t, "streams created", []string(nil), created)
}

func TestProvisionWithAnInboxPrefixTheCredsDoNotAllowExitsWithTwo(t *testing.T) {
	url := startDenying(t, nil).URLs()[0]
	logs := &logBuffer{}

	code := provisionWithin(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(credsValues(t, url, testInstance, nil)),
		Stderr:   logs,
		Hostname: podHostname,
	}, provisionBudget)

	if code != exitConfig {
		t.Errorf("exit = %d, want %d:\n%s", code, exitConfig, logs.String())
	}
	assertDiff(t, "denials", []map[string]any{
		{
			"level":  "ERROR",
			"prefix": "_INBOX.processor",
			"hint": "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
				"take the value from the generator output",
		},
	}, picked(logs.all(t, "nats.inbox_prefix_denied"), "level", "prefix", "hint"))
}

func TestProvisionLeavesNothingForAStrictVerify(t *testing.T) {
	tests := []struct {
		name  string
		args  map[string]string
		drift func(t *testing.T, url string)
	}{
		{
			name: "the defaults",
		},
		{
			name: "a larger stream",
			args: map[string]string{
				envStreamMaxBytes: largerStreamBytes,
			},
		},
		{
			name: "a longer duplicate window",
			args: map[string]string{
				envDuplicateWindow: longerStreamWindow,
			},
		},
		{
			name: "s2 compression",
			args: map[string]string{
				envStreamCompression: "s2",
			},
		},
		{
			name: "a larger graph",
			args: map[string]string{
				envGraphMaxNodes: largerGraph,
			},
		},
		{
			name: "a shrunk stream with a short window",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shrunkStreamBytes
					c.Duplicates = shortStreamWindow
				})
			},
		},
		{
			name: "a removed dead-letter stream",
			drift: func(t *testing.T, url string) {
				dropStream(t, url, natsjs.DeadLetterStream)
			},
		},
		{
			name: "a short checkpoint bucket",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shortObjectBytes
					c.Duplicates = shortObjectWindow
				})
			},
		},
		{
			name: "an oversized checkpoint bucket",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = oversizedObjectBytes
				})
			},
		},
		{
			name: "a shorter lease TTL",
			drift: func(t *testing.T, url string) {
				editStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = shortLeaseTTL
					c.Duplicates = shortLeaseTTL
				})
			},
		},
		{
			name: "a longer lease TTL",
			drift: func(t *testing.T, url string) {
				editStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = longLeaseTTL
				})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := natsjstest.Start(t, singleNATSNode).URLs()[0]
			values := provisionerValues(t, url, tt.args)
			if tt.drift != nil {
				provisioned(t, values)
				tt.drift(t, url)
			}

			provisioned(t, values)

			if diff := cmp.Diff(strictView{}, strictlyVerified(t, values)); diff != "" {
				t.Errorf("strict verify after provision (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTwoConcurrentProvisionsConverge(t *testing.T) {
	for round := range provisionRounds {
		url := natsjstest.Start(t, singleNATSNode).URLs()[0]
		values := provisionerValues(t, url, nil)
		runs := make([]provisionRun, provisionsPerRound)
		var started sync.WaitGroup
		for index := range runs {
			started.Go(func() {
				runs[index] = provisionWithValues(values)
			})
		}
		started.Wait()

		for index, got := range runs {
			if got.Code != exitOK {
				t.Fatalf("round %d provision %d = %d, want %d:\n%s", round, index, got.Code, exitOK, got.Stderr)
			}
		}
		if diff := cmp.Diff(strictView{}, strictlyVerified(t, values)); diff != "" {
			t.Fatalf("round %d strict verify (-want +got):\n%s", round, diff)
		}
	}
}

func TestProvisionWithImmutableDriftExitsWithTwo(t *testing.T) {
	url := natsjstest.Start(t, singleNATSNode).URLs()[0]
	values := provisionerValues(t, url, nil)
	provisioned(t, values)
	stream := spansStreamP0
	editStream(t, url, stream, func(c *jetstream.StreamConfig) {
		c.MaxAge = driftedMaxAge
	})

	got := provisionWithValues(values)

	if got.Code != exitConfig {
		t.Fatalf("provision = %d, want %d:\n%s", got.Code, exitConfig, got.Stderr)
	}
	for _, want := range []string{topologyDriftEvent, "max_age", runbookSection} {
		if !strings.Contains(got.Stderr, want) {
			t.Errorf("stderr misses %q:\n%s", want, got.Stderr)
		}
	}
	if kept := streamConfig(t, url, stream).MaxAge; kept != driftedMaxAge {
		t.Errorf("max age after provision = %s, want %s left as it was", kept, driftedMaxAge)
	}
}

const (
	wantProvisionHint  = "run faultline provision"
	reminderStep       = waitReportPeriod
	remindersBeforeFix = 3
	olderConfigVersion = "0"
	newerConfigVersion = "2"
	roleExitDeadline   = 20 * time.Second
)

type steppingWallClock struct {
	offset atomic.Int64
}

func (c *steppingWallClock) Now() time.Time {
	return time.Now().Add(time.Duration(c.offset.Add(int64(reminderStep))))
}

func roleValues(t *testing.T, url string) map[string]string {
	t.Helper()
	return credsValues(t, url, testInstance, nil)
}

func startCredsRole(t *testing.T, values map[string]string) *partitionRun {
	t.Helper()
	setup, err := loadProcessor(processOf(values))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	run := &partitionRun{
		logs:  &logBuffer{},
		graph: &memgraph.Store{},
		sig:   newFakeNotify(),
	}
	run.life = newLifecycle(testLogger(run.logs))
	conn, conns := connLayer(&setup.NATS, run.life, testLogger(run.logs))
	partition, unit := partitionLayer(&setup.Partition, conns, run.graph, run.life, testLogger(run.logs))
	unit.clock = &steppingWallClock{}
	run.unit = unit
	run.role = &stack{
		layers: []layer{
			conn,
			partition,
		},
	}
	run.done = launchRoleWith(t, run.role, run.sig.notify, run.life)
	return run
}

func remindedWithHint(t *testing.T, logs *logBuffer) func() bool {
	t.Helper()
	return func() bool {
		hinted := lo.Filter(logs.all(t, eventStillWaiting), func(record map[string]any, _ int) bool {
			return record["state"] == string(stateWaitingStreams) && record["hint"] == wantProvisionHint
		})
		return len(hinted) >= remindersBeforeFix
	}
}

func streamAPIErrors(t *testing.T, logs *logBuffer) []map[string]any {
	t.Helper()
	return lo.Filter(logs.all(t, "nats.error"), func(record map[string]any, _ int) bool {
		return strings.Contains(fmt.Sprint(record["error"]), streamAPIPrefix)
	})
}

func setConfigVersion(version string) func(*jetstream.StreamConfig) {
	return func(c *jetstream.StreamConfig) {
		c.Metadata[configVersionKey] = version
	}
}

func memoryLeaseBucket(t *testing.T, url string) {
	t.Helper()
	dropStream(t, url, leaseStream)
	_, err := natsjstest.JetStream(t, url).CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:  lease.Bucket,
		TTL:     leaseTTL,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("create a memory lease bucket: %v", err)
	}
}

func TestARoleWithCredsWaitsUntilProvisionRepairs(t *testing.T) {
	tests := []struct {
		name  string
		drift func(t *testing.T, url string)
	}{
		{
			name: "nothing provisioned",
		},
		{
			name: "a removed dead-letter stream",
			drift: func(t *testing.T, url string) {
				dropStream(t, url, natsjs.DeadLetterStream)
			},
		},
		{
			name: "an older topology",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, setConfigVersion(olderConfigVersion))
			},
		},
		{
			name: "a shorter duplicate window",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = shortStreamWindow
				})
			},
		},
		{
			name: "a smaller checkpoint bucket",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shortObjectBytes
				})
			},
		},
		{
			name: "a shorter checkpoint duplicate window",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = shortObjectWindow
				})
			},
		},
		{
			name: "a shorter lease TTL",
			drift: func(t *testing.T, url string) {
				editStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = shortLeaseTTL
					c.Duplicates = shortLeaseTTL
				})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := startRoleAuth(t).URLs()[0]
			provisioner := provisionerValues(t, url, nil)
			if tt.drift != nil {
				provisioned(t, provisioner)
				tt.drift(t, url)
			}
			run := startCredsRole(t, roleValues(t, url))

			eventually(t, "reminders with the hint", remindedWithHint(t, run.logs))
			select {
			case code := <-run.done:
				t.Fatalf("the role exited with %d while waiting for provision:\n%s", code, run.logs.String())
			default:
			}
			if run.life.Served() {
				t.Fatalf("the role served before provision repaired it:\n%s", run.logs.String())
			}
			provisioned(t, provisioner)
			eventually(t, "serving after provision", run.life.Served)
			run.stopCleanly(t)

			assertDiff(t, "nats errors on the stream API", []map[string]any(nil), streamAPIErrors(t, run.logs))
		})
	}
}

func TestARoleWithCredsExitsWithTwo(t *testing.T) {
	tests := []struct {
		name  string
		drift func(t *testing.T, url string)
		want  string
	}{
		{
			name: "an immutable field",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxAge = driftedMaxAge
				})
			},
			want: "max_age",
		},
		{
			name: "a newer topology",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, setConfigVersion(newerConfigVersion))
			},
			want: spansStreamP0,
		},
		{
			name:  "a memory lease bucket",
			drift: memoryLeaseBucket,
			want:  "storage",
		},
		{
			name: "a checkpoint bucket with direct get flipped",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.AllowDirect = !c.AllowDirect
				})
			},
			want: objectStreamP0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := startRoleAuth(t).URLs()[0]
			provisioned(t, provisionerValues(t, url, nil))
			tt.drift(t, url)
			run := startCredsRole(t, roleValues(t, url))

			select {
			case code := <-run.done:
				assertCode(t, code, exitConfig, run.logs)
			case <-time.After(roleExitDeadline):
				run.sig.send()
				<-run.done
				t.Fatalf("the role did not exit on drift:\n%s", run.logs.String())
			}
			drift := run.logs.event(t, topologyDriftEvent)
			for _, want := range []string{tt.want, runbookSection, wantProvisionHint} {
				if !strings.Contains(fmt.Sprint(drift["diff"], drift["hint"]), want) {
					t.Errorf("%s misses %q: %v", topologyDriftEvent, want, drift)
				}
			}
		})
	}
}

func TestARoleWithCredsServesOnCapacityDrift(t *testing.T) {
	tests := []struct {
		name      string
		drift     func(t *testing.T, url string)
		want      string
		wantRatio bool
	}{
		{
			name: "a shrunk stream",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shrunkStreamBytes
				})
			},
			want: "max_bytes",
		},
		{
			name: "a compressed stream",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Compression = jetstream.S2Compression
				})
			},
			want: "compression",
		},
		{
			name: "direct get turned on",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.AllowDirect = true
				})
			},
			want: "allow_direct",
		},
		{
			name: "a longer duplicate window",
			drift: func(t *testing.T, url string) {
				editStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = longStreamWindow
				})
			},
			want: "duplicate_window",
		},
		{
			name: "an oversized checkpoint bucket",
			drift: func(t *testing.T, url string) {
				editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = oversizedObjectBytes
				})
			},
			want:      objectStreamP0,
			wantRatio: true,
		},
		{
			name: "a longer lease TTL",
			drift: func(t *testing.T, url string) {
				editStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = longLeaseTTL
				})
			},
			want:      lease.Bucket,
			wantRatio: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := startRoleAuth(t).URLs()[0]
			provisioned(t, provisionerValues(t, url, nil))
			tt.drift(t, url)
			run := startCredsRole(t, roleValues(t, url))

			eventually(t, "serving", run.life.Served)
			run.stopCleanly(t)

			notes := lo.Filter(run.logs.all(t, eventStreamNotes), func(record map[string]any, _ int) bool {
				ratio, _ := record["ratio"].(float64)
				return strings.Contains(fmt.Sprint(record["diff"]), tt.want) && ratio > 1 == tt.wantRatio
			})
			if len(notes) == 0 {
				t.Errorf("no %s names %q:\n%s", eventStreamNotes, tt.want, run.logs.String())
			}
		})
	}
}

func TestProvisionCoversEveryPartition(t *testing.T) {
	url := natsjstest.Start(t, singleNATSNode).URLs()[0]
	setup, err := loadProcessor(processOf(provisionerValues(t, url, nil)))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	setup.Partition.Streams.Partitions = provisionedPartitions
	provisioner := dialTest(t, url)

	if err := provisionCheckpoints(t.Context(), provisioner, &setup.Partition, testLogger(&logBuffer{})); err != nil {
		t.Fatalf("provisionCheckpoints: %v", err)
	}

	conn := dialTest(t, url)
	for partition := range uint16(provisionedPartitions) {
		setup.Partition.Partition = partition
		options := checkpointOptions(&setup.Partition, 1)
		options.Mode = natsjs.VerifyProvisioned
		options.Clock = clock.System{}
		_, notes, err := checkpoint.Open(t.Context(), conn, natsjstest.Held{}, options)
		if err != nil {
			t.Errorf("partition %d: provisioned checkpoint.Open after provision: %v", partition, err)
		}
		assertDiff(t, fmt.Sprintf("partition %d checkpoint notes", partition), []natsjs.Drift(nil), notes)
	}
}

func TestProvisionWarnsWhenAStreamShrinksBelowWhatItHolds(t *testing.T) {
	url := natsjstest.Start(t, singleNATSNode).URLs()[0]
	values := provisionerValues(t, url, nil)
	provisioned(t, values)
	publishHeld(t, url, spansSubjectP0, heldRecords)
	setup, err := loadProcessor(processOf(values))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	setup.Partition.Streams.MaxBytesPerPartition = shrunkBelowHeldBytes
	logs := &logBuffer{}

	err = provisionAll(t.Context(), &setup, testLogger(logs))

	if err != nil {
		t.Fatalf("provision = %v, want exit %d", err, exitOK)
	}
	held := streamInfo(t, url, spansStreamP0)
	if held.Config.MaxBytes != shrunkBelowHeldBytes {
		t.Errorf("max bytes = %d, want exactly the wanted %d", held.Config.MaxBytes, shrunkBelowHeldBytes)
	}
	if held.State.Msgs != heldRecords {
		t.Errorf("stream holds %d spans after the shrink, want all %d still unread", held.State.Msgs, heldRecords)
	}
	assertUsageWarn(t, logs, eventShrunkBelowUsage, spansStreamP0, strconv.Itoa(shrunkBelowHeldBytes))
}

func TestProvisionWarnsWhenACheckpointBucketHoldsMoreThanItWants(t *testing.T) {
	url := natsjstest.Start(t, singleNATSNode).URLs()[0]
	values := provisionerValues(t, url, nil)
	provisioned(t, values)
	setup, err := loadProcessor(processOf(values))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	want := checkpointOptions(&setup.Partition, 0).MaxBytes
	editStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
		c.MaxBytes = oversizedObjectBytes
	})
	publishHeld(t, url, objectChunkSubjectP0, int(want/heldRecordBytes)+1)
	logs := &logBuffer{}

	err = provisionAll(t.Context(), &setup, testLogger(logs))

	if err != nil {
		t.Fatalf("provision = %v, want exit %d", err, exitOK)
	}
	if got := streamConfig(t, url, objectStreamP0).MaxBytes; got != oversizedObjectBytes {
		t.Errorf("max bytes = %d, want the bucket left at %d while it holds more than %d", got, oversizedObjectBytes, want)
	}
	assertUsageWarn(t, logs, eventUsedAboveWant, objectStreamP0, strconv.FormatInt(want, 10))
}

func TestProvisionStopsWithOneWhenItRunsOutOfItsBudget(t *testing.T) {
	type args struct {
		url    func(t *testing.T, url string) string
		budget time.Duration
	}
	tests := []struct {
		name string
		args args
	}{
		{
			name: "a budget spent before the dial",
			args: args{
				url: func(_ *testing.T, url string) string {
					return url
				},
				budget: time.Nanosecond,
			},
		},
		{
			name: "a budget spent while the probe waits for NATS",
			args: args{
				url: func(t *testing.T, url string) string {
					return silencedProbes(t, url).URL()
				},
				budget: probeOutlivedBudget,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := tt.args.url(t, natsjstest.Start(t, singleNATSNode).URLs()[0])
			logs := &logBuffer{}

			code := provisionWithin(&process{
				Args:     []string{provisionArg},
				Lookup:   environment(provisionerValues(t, url, nil)),
				Stderr:   logs,
				Hostname: podHostname,
			}, tt.args.budget)

			if code != exitFailure {
				t.Errorf("exit = %d, want %d:\n%s", code, exitFailure, logs.String())
			}
			if got := logs.event(t, eventProvisionTimeout)["level"]; got != slog.LevelError.String() {
				t.Errorf("%s level = %v, want %s:\n%s", eventProvisionTimeout, got, slog.LevelError, logs.String())
			}
		})
	}
}

func TestProvisionExitsTwoOnADriftAndReportsATimeoutOnlyForACallItsBudgetCut(t *testing.T) {
	type args struct {
		err   error
		spent bool
	}
	type want struct {
		code  int
		event string
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a drift found as the budget ran out",
			args: args{
				err:   fmt.Errorf("verify: %w", natsjs.ErrStreamDrift),
				spent: true,
			},
			want: want{
				code:  driftExit,
				event: topologyDriftEvent,
			},
		},
		{
			name: "a drift next to a call the spent budget cut",
			args: args{
				err:   errors.Join(natsjs.ErrStreamDrift, context.DeadlineExceeded),
				spent: true,
			},
			want: want{
				code:  driftExit,
				event: topologyDriftEvent,
			},
		},
		{
			name: "a call the spent budget cut",
			args: args{
				err:   fmt.Errorf("ensure: %w", context.DeadlineExceeded),
				spent: true,
			},
			want: want{
				code:  unknownExit,
				event: timedOutEvent,
			},
		},
		{
			name: "a call cut by its own timeout",
			args: args{
				err: fmt.Errorf("probe: %w", context.DeadlineExceeded),
			},
			want: want{
				code: unknownExit,
			},
		},
		{
			name: "a refused call as the budget ran out",
			args: args{
				err:   errors.New("refused"),
				spent: true,
			},
			want: want{
				code: unknownExit,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := budgetCtx(t, tt.args.spent)
			logs := &logBuffer{}
			var stderr bytes.Buffer

			code := provisionFailure(ctx, &stderr, testLogger(logs), timedOut(ctx, tt.args.err), "")

			got := want{
				code:  code,
				event: errorEvent(t, logs),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("outcome (-want +got):\n%s\n%s", diff, logs.String())
			}
		})
	}
}

func budgetCtx(t *testing.T, spent bool) context.Context {
	t.Helper()
	if !spent {
		return t.Context()
	}
	ctx, cancel := context.WithTimeoutCause(t.Context(), 0, errProvisionTimedOut)
	t.Cleanup(cancel)
	<-ctx.Done()
	return ctx
}

func errorEvent(t *testing.T, logs *logBuffer) string {
	t.Helper()
	for _, record := range logs.records(t) {
		if record["level"] == slog.LevelError.String() {
			return fmt.Sprint(record["msg"])
		}
	}
	return ""
}

func publishHeld(t *testing.T, url, subject string, records int) {
	t.Helper()
	js := natsjstest.JetStream(t, url)
	payload := make([]byte, heldRecordBytes)
	for range records {
		if _, err := js.Publish(t.Context(), subject, payload); err != nil {
			t.Fatalf("publish %s: %v", subject, err)
		}
	}
}

func streamInfo(t *testing.T, url, name string) *jetstream.StreamInfo {
	t.Helper()
	stream, err := natsjstest.JetStream(t, url).Stream(t.Context(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	return stream.CachedInfo()
}

func assertUsageWarn(t *testing.T, logs *logBuffer, event, bucket, want string) {
	t.Helper()
	warnings := lo.Filter(logs.all(t, event), func(record map[string]any, _ int) bool {
		ratio, _ := record["ratio"].(float64)
		return record["level"] == slog.LevelWarn.String() &&
			record["bucket"] == bucket &&
			record["want"] == want &&
			record["used"] != nil &&
			ratio > 1
	})
	if len(warnings) != 1 {
		t.Errorf("want one %s Warn with bucket %s, want %s, used and a ratio over one, got:\n%s", event, bucket, want,
			logs.String())
	}
}

func TestAnIngesterWithCredsWaitsWithTheProvisionHint(t *testing.T) {
	url := startRoleAuth(t).URLs()[0]
	setup, err := loadProcessor(processOf(roleValues(t, url)))
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logBuffer{}, newFakeNotify()
	life := newLifecycle(testLogger(logs))
	options := testJournalOptions()
	options.Topology = setup.Partition.Streams
	conn, conns := connLayer(&setup.NATS, life, testLogger(logs))
	published, _ := journalLayer(conns, setup.NATS.verifyMode(), options, life, testLogger(logs))
	done := launchRoleWith(t, &stack{
		layers: []layer{conn, published},
	}, notify.notify, life)

	waiting := lineWith(t, logs, eventWaitPrefix+reasonStreamsNotReady, "hint", wantProvisionHint)
	eventually(t, "waiting with the provision hint", waiting)
	provisioned(t, provisionerValues(t, url, nil))
	eventually(t, "serving after provision", life.Served)
	notify.send()

	assertCode(t, <-done, exitOK, logs)
}

func TestProvisionExitsWithOneWhenTheProbeCannotAnswer(t *testing.T) {
	url := natsjstest.Start(t, singleNATSNode).URLs()[0]
	conn, err := natsjs.Dial(t.Context(), natsSetup(url).connOptions(nil))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := closeConn(t.Context(), conn); err != nil {
		t.Fatalf("close: %v", err)
	}
	logs := &logBuffer{}
	var stderr bytes.Buffer

	err = checkProvisioner(t.Context(), conn)
	code := provisionFailure(t.Context(), &stderr, testLogger(logs), err, "")

	if code != unknownExit {
		t.Errorf("exit = %d, want %d for a probe that got no answer: %v", code, unknownExit, err)
	}
	assertNoLine(t, logs, topologyDriftEvent)
}
