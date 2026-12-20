package main

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"connectrpc.com/connect"
	"github.com/samber/lo"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease/leasetest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	journalLayerName      = "journal"
	partitionLayer        = "p0"
	acceptedBeforeSigterm = 200
	tinyPairingTTL        = "1ms"
	deadOwner             = "dead-owner/1"
	intruderOwner         = "intruder/1"
	directoryLayerName    = "directory"
	injectedComponent     = "directory/injected-exit"
)

var (
	errOTLPRefused  = errors.New("otlp port refused")
	errInjectedExit = errors.New("injected component exit")
	allStopOrder    = []any{"p0", "otlp", "journal", "directory", "stats", "conn", "http", "tracing"}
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
	r.done = rolestacktest.Start(t, rolestacktest.With(r.role, r.life, logtest.Logger(r.logs)), r.sig.Context)
	return r
}

func startAll(t *testing.T, values map[string]string) *allRun {
	t.Helper()
	run := buildAll(t, values).launch(t)
	waittest.EventuallyLogged(t, "all serving", run.life.Served, run.logs)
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
			name: "a stream replica count NATS does not allow",
			args: map[string]string{
				envNATSURL:        testNATSURL,
				envStreamReplicas: "2",
			},
			want: "STREAM_REPLICAS: 2 replicas, want 1, 3 or 5",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args[envMemoryLimit] = "1MiB"
			tt.args[envCheckpointDir] = t.TempDir()
			assertRefusedWithTheLine(t, commandAll, withIdentity(t, tt.args, rights.AllName), tt.want)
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
	missing := lo.Reject(finalStatsKeys, func(key string, _ int) bool {
		return lo.HasKey(last, key)
	})
	difftest.Assert(t, "keys missing from the final pipeline.stats", []string{}, missing)
	difftest.Assert(t, "final", true, last["final"])
	logtest.AssertErrors(t, run.logs)
	difftest.Assert(t, "lease released", false, leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])))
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
	gateReady(run.layer(t, partitionLayer), &partitionDown)
	gateReady(run.layer(t, journalLayerName), &journalDown)
	run.launch(t)
	waittest.EventuallyLogged(t, "all serving", run.life.Served, run.logs)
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
	gated.Ready = func() bool {
		return !down.Load() && ready()
	}
}

type refusedOTLP struct{}

func (refusedOTLP) Start(context.Context, rolestack.Supervisor) error {
	return &rolestack.StageError{
		Stage: "otlp/listen",
		Err:   errOTLPRefused,
	}
}

func (refusedOTLP) Stop(context.Context) error { return nil }

func TestAllIngestStartFailureStopsBeforeTheProcessorTakesTheLease(t *testing.T) {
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
		"layer_stopped stats",
		"layer_stopped conn",
		"layer_stopped http",
		"layer_stopped tracing",
	}, rolestacktest.StopLines(t, run.logs))
	difftest.Assert(t, "lease taken", false, leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])))
	difftest.Assert(t, "p0 waited for the lease", false, logtest.LineWith(t, run.logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease))())
	logtest.AssertNoLine(t, run.logs, rolestack.EventPipelineStats)
}

func TestAllAcceptsAnExportWhileTheProcessorWaitsForADeadOwnersLease(t *testing.T) {
	cluster := provisionedNATS(t)
	plantLease(t, cluster.URLs(), deadOwner)
	run := buildAll(t, allEnvironment(t, cluster.URLs())).launch(t)
	waittest.EventuallyLogged(t, "p0 waiting for the lease", waitingLease(t, run.logs), run.logs)

	_, err := run.exporter(t).Export(t.Context(), callRequest(1))

	difftest.Assert(t, "Export error", nil, err)
	difftest.Assert(t, "readyz", http.StatusServiceUnavailable, statusOf(t, run.setup.Config.APIAddr, readyPath))
	run.sig.Send()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
	difftest.Assert(t, "stop order", allStopOrder, logtest.Values(run.logs.All(t, rolestack.EventLayerStopped), "layer"))
	logtest.AssertNoLine(t, run.logs, rolestack.EventPipelineStats)
}

func TestAnIngestExitWhileAllWaitsForTheLeaseStopsWithCodeOneAndLeavesTheKey(t *testing.T) {
	cluster := provisionedNATS(t)
	plantLease(t, cluster.URLs(), deadOwner)
	run := buildAll(t, allEnvironment(t, cluster.URLs()))
	exit := make(chan struct{})
	exitOn(run.layer(t, directoryLayerName), exit)
	run.launch(t)
	waittest.EventuallyLogged(t, "p0 waiting for the lease", waitingLease(t, run.logs), run.logs)

	close(exit)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventComponentExit)
	difftest.Assert(t, "stop order", allStopOrder, logtest.Values(run.logs.All(t, rolestack.EventLayerStopped), "layer"))
	difftest.Assert(t, "lease owner", deadOwner, leaseOwner(t, cluster.URLs()))
	logtest.AssertNoLine(t, run.logs, rolestack.EventPipelineStats)
}

func TestALeaseLostWhileAllServesStopsWithCodeOneAndLeavesTheIntrudersKey(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the lease TTL")
	}
	cluster := provisionedNATS(t)
	run := startAll(t, allEnvironment(t, cluster.URLs()))

	plantLease(t, cluster.URLs(), intruderOwner)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	difftest.Assert(t, "lease.lost partition", "p0", run.logs.Event(t, rolestack.EventLeaseLost)["partition"])
	difftest.Assert(t, "stop order", allStopOrder, stoppedLayers(t, run.logs))
	difftest.Assert(t, "lease owner", intruderOwner, leaseOwner(t, cluster.URLs()))
}

func stoppedLayers(t *testing.T, logs *logtest.Buffer) []any {
	t.Helper()
	return lo.Map(rolestacktest.StopLines(t, logs), func(line string, _ int) any {
		return line[strings.LastIndex(line, " ")+1:]
	})
}

func plantLease(t *testing.T, urls []string, owner string) {
	t.Helper()
	kv := leasetest.Bucket(t, natsjstest.JetStream(t, urls[0]))
	if _, err := kv.Put(t.Context(), leasetest.FirstPartitionKey, []byte(owner)); err != nil {
		t.Fatalf("plant the lease of %s: %v", owner, err)
	}
}

func leaseOwner(t *testing.T, urls []string) string {
	t.Helper()
	entry, err := leasetest.Bucket(t, natsjstest.JetStream(t, urls[0])).Get(t.Context(), leasetest.FirstPartitionKey)
	if err != nil {
		t.Fatalf("read the lease key: %v", err)
	}
	return string(entry.Value())
}

func waitingLease(t *testing.T, logs *logtest.Buffer) func() bool {
	t.Helper()
	return logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease))
}

type exitingUnit struct {
	rolestack.Unit
	exit <-chan struct{}
}

func (u *exitingUnit) Start(ctx context.Context, sup rolestack.Supervisor) error {
	if err := u.Unit.Start(ctx, sup); err != nil {
		return err
	}
	sup.Spawn(injectedComponent, func() error {
		<-u.exit
		return errInjectedExit
	})
	return nil
}

func exitOn(layer *rolestack.Layer, exit <-chan struct{}) {
	layer.Unit = &exitingUnit{
		Unit: layer.Unit,
		exit: exit,
	}
	layer.Components = append(layer.Components, injectedComponent)
}

func TestTheAllRoleFitsTheDefaultMemoryLimitWithEveryProcessorAndIngesterContribution(t *testing.T) {
	parts := allContributions(t, map[string]string{})

	if err := membudget.Check(parts, defaultMemoryLimit); err != nil {
		t.Errorf("all does not fit the default GOMEMLIMIT: %v", err)
	}
	want := slices.Compact(contributionNames(append(processorContributions(t), ingesterContributions(t)...)))
	difftest.Assert(t, "all contributions by name, each once", want, contributionNames(parts))
}

func contributionNames(parts []membudget.Contribution) []string {
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		names = append(names, part.Name)
	}
	slices.Sort(names)
	return names
}
