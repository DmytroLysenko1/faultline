package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"

	"connectrpc.com/connect"
	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	journalLayerName      = "journal"
	acceptedBeforeSigterm = 200
	tinyPairingTTL        = "1ms"
)

var (
	errOTLPRefused = errors.New("otlp port refused")
	allStopOrder   = []any{"otlp", "journal", "directory", "p0", "stats", "conn", "http", "tracing"}
)

type allRun struct {
	setup *allSetup
	logs  *logtest.Buffer
	life  *rolestack.Lifecycle
	role  *rolestack.Stack
	sig   *signaltest.Notify
	done  <-chan rolestack.ExitCode
}

func allEnvironment(t *testing.T, urls []string) map[string]string {
	t.Helper()
	return processorEnvironment(t, map[string]string{
		envNATSURL:  strings.Join(urls, ","),
		envAPIAddr:  porttest.Free(t),
		envOTLPAddr: porttest.Free(t),
	})
}

func buildAll(t *testing.T, values map[string]string) *allRun {
	t.Helper()
	setup, err := loadAll(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadAll: %v", err)
	}
	run := &allRun{
		setup: &setup,
		logs:  &logtest.Buffer{},
		sig:   signaltest.NewNotify(),
	}
	run.life = rolestack.NewLifecycle(logtest.Logger(run.logs))
	run.role = stackOf(t)(allStack(run.setup, run.life, logtest.Logger(run.logs)))
	return run
}

func (r *allRun) launch(t *testing.T) *allRun {
	t.Helper()
	grantTestToken(t, r.setup.Journal.Tenant, r.setup.NATS.URLs...)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("all role log:\n%s", r.logs)
		}
	})
	r.done = rolestacktest.Start(t, rolestacktest.With(r.role, r.life, logtest.Logger(r.logs)), r.sig.Context)
	return r
}

func startAll(t *testing.T, values map[string]string) *allRun {
	t.Helper()
	run := buildAll(t, values).launch(t)
	waittest.Eventually(t, "all serving", run.life.Served)
	return run
}

func (r *allRun) graphs(t *testing.T) faultlinev1connect.GraphServiceClient {
	t.Helper()
	return faultlinev1connect.NewGraphServiceClient(h2cClient(t), "http://"+r.setup.Config.APIAddr, connect.WithGRPC())
}

func (r *allRun) exporter(t *testing.T) ptraceotlp.GRPCClient {
	t.Helper()
	return ptraceotlp.NewGRPCClient(otlptest.Dial(t, r.setup.Config.OTLPAddr))
}

func (r *allRun) layersUpTo(name string) int {
	return slices.IndexFunc(r.role.Layers, func(entry rolestack.Layer) bool {
		return entry.Name == name
	}) + 1
}

func (r *allRun) layer(t *testing.T, name string) *rolestack.Layer {
	t.Helper()
	for index := range r.role.Layers {
		if r.role.Layers[index].Name == name {
			return &r.role.Layers[index]
		}
	}
	t.Fatalf("the all stack has no layer %s", name)
	return nil
}

func TestTheAllCommandRefusesToStartWithoutNATS(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "no NATS url",
			args: map[string]string{},
			want: "NATS_URL: required",
		},
		{
			name: "credentials in the url",
			args: map[string]string{
				envNATSURL: userinfoURL,
			},
			want: "NATS_URL: url 1 carries credentials, put them in NATS_CREDS_FILE",
		},
		{
			name: "a stream replica count NATS does not allow",
			args: map[string]string{
				envNATSURL:        testNATSURL,
				envStreamReplicas: "2",
			},
			want: envStreamReplicas,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			tt.args[envMemoryLimit] = "1MiB"
			tt.args[envCheckpointDir] = t.TempDir()

			code := realMain(&process{
				Args:           []string{commandAll},
				Lookup:         environment(tt.args),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stderr:         &stderr,
				Hostname:       podHostname,
			})

			difftest.Assert(t, "code", exitConfig, code)
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.want)
			}
			if strings.Contains(stderr.String(), secretMarker) {
				t.Errorf("stderr = %q carries the password", stderr.String())
			}
		})
	}
}

func TestTheIngesterDoesNotReadTheProcessorVariables(t *testing.T) {
	values := map[string]string{
		envNATSURL:           testNATSURL,
		envPairingTTL:        tinyPairingTTL,
		envPairingMaxPending: "abc",
		envGraphMaxNodes:     "abc",
		envTombstoneTTL:      tinyPairingTTL,
		envWindowSize:        "7s",
		envAPIResponseBudget: "1",
		envIdleAdvanceAfter:  tinyPairingTTL,
	}

	_, err := loadIngester(processOf(withIdentity(t, values, rights.IngesterName)), clock.System{})

	if err != nil {
		t.Errorf("loadIngester = %v, want the processor variables left unread", err)
	}
}

func TestAnIngesterWithAOneMillisecondPairingTTLReachesServing(t *testing.T) {
	cluster := provisionedNATS(t)
	setup, err := loadIngester(processOf(withIdentity(t, map[string]string{
		envNATSURL:    strings.Join(cluster.URLs(), ","),
		envAPIAddr:    porttest.Free(t),
		envOTLPAddr:   porttest.Free(t),
		envPairingTTL: tinyPairingTTL,
	}, rights.IngesterName)), clock.System{})
	if err != nil {
		t.Fatalf("loadIngester: %v", err)
	}
	logs := &logtest.Buffer{}
	notify, done, life := serveIngester(t, &setup, logs)

	waittest.Eventually(t, "ingester serving", life.Served)
	difftest.Assert(t, "readyz", http.StatusOK, statusOf(t, setup.Config.APIAddr, readyPath))

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}

func TestAllRoleServesAnExportedCallAndStopsCleanly(t *testing.T) {
	cluster := provisionedNATS(t)
	run := startAll(t, allEnvironment(t, cluster.URLs()))
	if _, err := run.exporter(t).Export(t.Context(), callRequest(1)); err != nil {
		t.Fatalf("Export: %v", err)
	}
	graphs := run.graphs(t)
	waittest.Eventually(t, "the call in GetGraph", func() bool {
		return calls(t, graphs) == 1
	})
	difftest.Assert(t, "healthz", http.StatusOK, statusOf(t, run.setup.Config.APIAddr, healthPath))

	run.sig.Send()

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
	difftest.Assert(t, "stop order", allStopOrder, logtest.Values(run.logs.All(t, rolestack.EventLayerStopped), "layer"))
	final := run.logs.All(t, rolestack.EventPipelineStats)
	last := final[len(final)-1]
	missing := lo.Reject(finalStatsKeys, func(key string, _ int) bool { return lo.HasKey(last, key) })
	difftest.Assert(t, "keys missing from the final pipeline.stats", []string{}, missing)
	difftest.Assert(t, "final", true, last["final"])
	logtest.AssertErrors(t, run.logs)
	difftest.Assert(t, "lease released", false, leaseKeyExists(t, cluster.URLs()[0]))
}

func TestEverythingAllAcceptedBeforeSigtermIsInTheGraphAfterARestart(t *testing.T) {
	cluster := provisionedNATS(t)
	values := allEnvironment(t, cluster.URLs())
	first := startAll(t, values)
	exporter := first.exporter(t)
	for exported := range uint32(acceptedBeforeSigterm) {
		if _, err := exporter.Export(t.Context(), callRequest(exported)); err != nil {
			t.Fatalf("Export %d: %v", exported, err)
		}
	}

	first.sig.Send()
	rolestacktest.AssertCode(t, <-first.done, rolestack.ExitOK, first.logs)
	second := startAll(t, values)

	graphs := second.graphs(t)
	waittest.Eventually(t, "every accepted export in the graph", func() bool {
		return calls(t, graphs) == acceptedBeforeSigterm
	})
	second.sig.Send()
	rolestacktest.AssertCode(t, <-second.done, rolestack.ExitOK, second.logs)
}

func TestAllIsReadyOnlyWhileServingAndEveryLayerIsReady(t *testing.T) {
	cluster := provisionedNATS(t)
	run := buildAll(t, allEnvironment(t, cluster.URLs()))
	var partitionDown, journalDown atomic.Bool
	gateReady(run.layer(t, partitionLabel(0)), &partitionDown)
	gateReady(run.layer(t, journalLayerName), &journalDown)
	run.launch(t)
	waittest.Eventually(t, "all serving", run.life.Served)
	address := run.setup.Config.APIAddr

	got := []int{statusOf(t, address, readyPath)}
	partitionDown.Store(true)
	got = append(got, statusOf(t, address, readyPath))
	partitionDown.Store(false)
	journalDown.Store(true)
	got = append(got, statusOf(t, address, readyPath), statusOf(t, address, healthPath))
	journalDown.Store(false)
	got = append(got, statusOf(t, address, readyPath))

	want := []int{
		http.StatusOK,
		http.StatusServiceUnavailable,
		http.StatusServiceUnavailable,
		http.StatusOK,
		http.StatusOK,
	}
	difftest.Assert(t, "readyz, p0 down, journal down, healthz, readyz", want, got)
	run.sig.Send()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
}

func gateReady(gated *rolestack.Layer, down *atomic.Bool) {
	ready := gated.Ready
	gated.Ready = func() bool { return !down.Load() && ready() }
}

type refusedOTLP struct{}

func (refusedOTLP) Start(context.Context, rolestack.Supervisor) error {
	return &rolestack.StageError{
		Stage: "otlp/listen",
		Err:   errOTLPRefused,
	}
}

func (refusedOTLP) Stop(context.Context) error { return nil }

func TestAllIngestStartFailureStopsTheProcessorThroughItsLayers(t *testing.T) {
	cluster := provisionedNATS(t)
	run := buildAll(t, allEnvironment(t, cluster.URLs()))
	run.layer(t, "otlp").Unit = refusedOTLP{}
	run.launch(t)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventStartFailed)
	difftest.Assert(t, "stage", "otlp/listen", run.logs.Event(t, rolestack.EventStartFailed)["stage"])
	difftest.Assert(t, "stop lines", []string{
		"layer_stopped otlp",
		"layer_stopped journal",
		"layer_stopped directory",
		"layer_stopped p0",
		"layer_stopped stats",
		"layer_stopped conn",
		"layer_stopped http",
		"layer_stopped tracing",
	}, rolestacktest.StopLines(t, run.logs))
	difftest.Assert(t, "lease released", false, leaseKeyExists(t, cluster.URLs()[0]))
	logtest.AssertNoLine(t, run.logs, rolestack.EventPipelineStats)
}

func TestALostLeaseWhileAllWaitsForStreamsStopsWithCodeOne(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the lease TTL")
	}
	cluster := provisionedNATS(t)
	run := buildAll(t, allEnvironment(t, cluster.URLs()))
	run.setup.Journal.Topology.DuplicateWindow = 2 * run.setup.Partition.Streams.DuplicateWindow
	run.role = stackOf(t)(allStack(run.setup, run.life, logtest.Logger(run.logs)))
	run.launch(t)
	waittest.EventuallyWithin(t, "journal waiting for the streams", leaseLossDeadline,
		logtest.LineWith(t, run.logs, rolestack.EventState, "state", string(rolestack.StateWaitingStreams)))
	kv, err := natsjstest.JetStream(t, cluster.URLs()[0]).KeyValue(t.Context(), lease.Bucket)
	if err != nil {
		t.Fatalf("lease bucket: %v", err)
	}

	if _, err := kv.Put(t.Context(), leaseKeyP0, []byte("intruder/1")); err != nil {
		t.Fatalf("take the key: %v", err)
	}

	select {
	case code := <-run.done:
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, run.logs)
	case <-time.After(leaseLossDeadline):
		t.Fatalf("all did not stop within %v of losing its lease", leaseLossDeadline)
	}
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	lost := run.logs.Event(t, rolestack.EventLeaseLost)
	difftest.Assert(t, "lease.lost", []any{"p0", "journal/await_streams"}, []any{lost["partition"], lost["stage"]})
	difftest.Assert(t, "served", false, run.life.Served())
	logtest.AssertNoLine(t, run.logs, rolestack.EventPipelineStats)
	difftest.Assert(t, "layers entered", run.layersUpTo(journalLayerName), len(rolestacktest.StopLines(t, run.logs)))
}

func TestTheAllRoleFitsTheDefaultMemoryLimit(t *testing.T) {
	setup, err := loadAll(processOf(processorEnvironment(t, map[string]string{})), clock.System{})
	if err != nil {
		t.Fatalf("loadAll: %v", err)
	}
	quiet := logtest.Logger(&logtest.Buffer{})
	parts := stackOf(t)(allStack(&setup, rolestack.NewLifecycle(quiet), quiet)).Contributions()

	if err := membudget.Check(parts, defaultMemoryLimit); err != nil {
		t.Errorf("all does not fit the default GOMEMLIMIT: %v", err)
	}
	want := []membudget.Contribution{
		{
			Name:  "api responses",
			Bytes: 268435456,
		},
		{
			Name:  "nats connections",
			Bytes: 16879616,
		},
		{
			Name:  "feed credit and pull",
			Bytes: 92274688,
		},
		{
			Name:  "pairing, graph and traffic",
			Bytes: 421652392,
		},
		{
			Name:  "snapshots",
			Bytes: 24611072,
		},
		{
			Name:  "batch apply",
			Bytes: 29100120,
		},
		{
			Name:  "checkpoint",
			Bytes: 6491273,
		},
		{
			Name:  "token directory",
			Bytes: tokens.SnapshotHeap,
		},
		{
			Name:  "records before pubAck",
			Bytes: 62914560,
		},
		{
			Name:  "otlp requests",
			Bytes: 461373440,
		},
		{
			Name:  "otlp connections",
			Bytes: 21299200,
		},
		{
			Name:  "admission tokens",
			Bytes: 458752,
		},
	}
	if diff := cmp.Diff(want, parts); diff != "" {
		t.Errorf("all contributions at defaults (-want +got):\n%s", diff)
	}
}

func TestAPartitionWithoutAGraphWarnsThatItsStatsFailed(t *testing.T) {
	logs := &logtest.Buffer{}
	empty := newPartitionUnit(&partitionConfig{}, nil, &memgraph.Store{}, clock.System{}, nil, logtest.Logger(logs))

	groups := empty.statsGroups(t.Context())

	difftest.Assert(t, "groups", []slog.Attr(nil), groups)
	failed := logs.All(t, eventStatsFailed)
	difftest.Assert(t, "warnings", 1, len(failed))
	if len(failed) == 1 && !strings.Contains(failed[0]["error"].(string), "no graph") {
		t.Errorf("pipeline.stats_failed = %v, want the missing graph as its error", failed[0])
	}
}

type droppedSnapshots struct{}

func (droppedSnapshots) Publish(context.Context, *topology.Snapshot) error {
	return nil
}

func TestAStatsLineWithoutAGraphKeepsThePipelineTimingsForTheNextLine(t *testing.T) {
	feed := processingtest.NewIterationFeed([]processing.Delivery{processingtest.NewDelivery(processingtest.Pairs(t, 1, 1))})
	clock := &clocktest.Ticking{
		At:   telemetrytest.Epoch(),
		Step: time.Millisecond,
	}
	pipeline := processingtest.NewPipeline(t, feed, processingtest.NewBuilder(t), droppedSnapshots{}, clock)
	if err := pipeline.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	unit := newPartitionUnit(&partitionConfig{}, nil, &memgraph.Store{}, clock, nil, logtest.Logger(&logtest.Buffer{}))
	unit.pipeline = pipeline

	difftest.Assert(t, "groups", []slog.Attr(nil), unit.statsGroups(t.Context()))
	if kept := pipeline.TakeTimings(); kept.Iteration <= 0 {
		t.Errorf("timings after a stats line without a graph = %+v, want the iteration kept for the next line", kept)
	}
}
