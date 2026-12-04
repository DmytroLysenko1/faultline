package main

import (
	"bytes"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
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

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
)

const (
	processorBreakdown = "pairing, graph and traffic 551.6 MiB, api responses 256.0 MiB, feed credit and pull 88.0 MiB, " +
		"batch apply 27.8 MiB, snapshots 23.5 MiB, nats connections 11.1 MiB, checkpoint 6.2 MiB"
	defaultLagSeconds = 96

	missingCheckpointDir  = "missing"
	fileCheckpointDir     = "file"
	readOnlyCheckpointDir = "read-only"
	readOnlyMode          = 0o500
	writableMode          = 0o700
	plainFileMode         = 0o600
)

var finalStatsKeys = []string{
	"final",
	"revision",
	"nodes",
	"edges",
	"pairing",
	"graph",
	"windows",
	"cardinality",
	"sketch",
	"pipeline",
	"alerts",
}

func checkpointDirFor(t *testing.T, kind string) string {
	t.Helper()
	dir := t.TempDir()
	switch kind {
	case missingCheckpointDir:
		return filepath.Join(dir, kind)
	case fileCheckpointDir:
		file := filepath.Join(dir, kind)
		if err := os.WriteFile(file, nil, plainFileMode); err != nil {
			t.Fatalf("write file: %v", err)
		}
		return file
	case readOnlyCheckpointDir:
		return readOnlyDir(t, dir)
	}
	return kind
}

func readOnlyDir(t *testing.T, dir string) string {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	if err := os.Chmod(dir, readOnlyMode); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dir, writableMode); err != nil {
			t.Errorf("chmod back: %v", err)
		}
	})
	return dir
}

func processorEnvironment(t *testing.T, extra map[string]string) map[string]string {
	t.Helper()
	return withIdentity(t, anonymousEnvironment(t, extra), rights.ProcessorName)
}

func anonymousEnvironment(t *testing.T, extra map[string]string) map[string]string {
	t.Helper()
	values := map[string]string{
		envNATSURL:       testNATSURL,
		envCheckpointDir: t.TempDir(),
	}
	maps.Copy(values, extra)
	return values
}

func processOf(values map[string]string) *process {
	return &process{
		Lookup:   environment(values),
		Hostname: podHostname,
	}
}

func TestLoadPartitionDefaultsAndRecovery(t *testing.T) {
	dir := t.TempDir()
	cfg, err := loadPartition(environment(map[string]string{
		envCheckpointDir:      dir,
		envCheckpointRecovery: "discard:p0:none@7",
	}))
	if err != nil {
		t.Fatalf("loadPartition: %v", err)
	}
	want := partitionConfig{
		FeedMaxBytes:       defaultFeedMaxBytes,
		CheckpointInterval: defaultCheckpointInterval,
		CheckpointDir:      dir,
	}
	if diff := cmp.Diff(want, cfg, cmpopts.IgnoreFields(partitionConfig{}, "Recovery")); diff != "" {
		t.Errorf("config (-want +got):\n%s", diff)
	}
	if cfg.Recovery == nil || cfg.Recovery.FirstSeq != 7 {
		t.Errorf("recovery %v, want none@7 of p0", cfg.Recovery)
	}
}

const memoryOverBudget = "worst-case memory exceeds"

func TestTheProcessorCommandRefusesItsConfigWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			"no checkpoint directory",
			map[string]string{
				envCheckpointDir: "",
			},
			"CHECKPOINT_DIR: ",
		},
		{
			"a missing checkpoint directory",
			map[string]string{
				envCheckpointDir: missingCheckpointDir,
			},
			"CHECKPOINT_DIR: ",
		},
		{
			"a checkpoint directory that is a file",
			map[string]string{
				envCheckpointDir: fileCheckpointDir,
			},
			"CHECKPOINT_DIR: ",
		},
		{
			"a read-only checkpoint directory",
			map[string]string{
				envCheckpointDir: readOnlyCheckpointDir,
			},
			"CHECKPOINT_DIR: ",
		},
		{
			"a feed past its ceiling",
			map[string]string{
				envFeedMaxBytes: "1GiB",
			},
			"FEED_MAX_BYTES: ",
		},
		{
			"a checkpoint interval below a second",
			map[string]string{
				envCheckpointInterval: "500ms",
			},
			"CHECKPOINT_INTERVAL: ",
		},
		{
			"a feed below its floor",
			map[string]string{
				envFeedMaxBytes: "32MiB",
			},
			"FEED_MAX_BYTES: ",
		},
		{
			"a checkpoint interval past a minute",
			map[string]string{
				envCheckpointInterval: "2m",
			},
			"CHECKPOINT_INTERVAL: ",
		},
		{
			"a recovery of another partition",
			map[string]string{
				envCheckpointRecovery: "discard:p1:none@0",
			},
			"another partition",
		},
		{
			"a recovery in the wrong form",
			map[string]string{
				envCheckpointRecovery: "discard",
			},
			"CHECKPOINT_RECOVERY: must be",
		},
		{
			"a memory limit below the worst case",
			map[string]string{
				envMemoryLimit: "1GiB",
			},
			memoryOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := processorEnvironment(t, tt.args)
			if values[envCheckpointDir] == "" {
				delete(values, envCheckpointDir)
			}
			if dir, set := values[envCheckpointDir]; set {
				values[envCheckpointDir] = checkpointDirFor(t, dir)
			}
			_, loadErr := loadProcessor(&process{
				Lookup:   environment(values),
				Hostname: podHostname,
			}, clock.System{})
			if loadErr == nil && tt.want != memoryOverBudget {
				t.Fatalf("loadProcessor accepted the config, want an error containing %q", tt.want)
			}
			var stderr bytes.Buffer
			code := realMain(&process{
				Args:           []string{commandProcessor},
				Lookup:         environment(values),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stderr:         &stderr,
				Hostname:       podHostname,
			})
			difftest.Assert(t, "code", exitConfig, code)
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.want)
			}
		})
	}
}

func TestTheProcessorFitsItsMemoryBudgetAtDefaults(t *testing.T) {
	setup, err := loadProcessor(&process{
		Lookup:   environment(processorEnvironment(t, nil)),
		Hostname: podHostname,
	}, clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs := &logtest.Buffer{}
	parts := stackOf(t)(processorStack(
		&setup,
		rolestack.NewLifecycle(logtest.Logger(logs)),
		logtest.Logger(logs),
	)).Contributions()
	difftest.Assert(t, "breakdown", processorBreakdown, membudget.Breakdown(parts))
	if err := membudget.Check(parts, defaultMemoryLimit); err != nil {
		t.Errorf("the processor does not fit the default GOMEMLIMIT: %v", err)
	}
	difftest.Assert(t, "pending", processorMaxPending, setup.Partition.Limits.MaxPending)
}

func TestTheProcessorCarriesItsRulesHashAndRestoreBudget(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Catalog)
	values := processorEnvironment(t, map[string]string{
		envRouteRulesFile: path,
	})
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	rules, err := routerules.LoadFile(path)
	if err != nil {
		t.Fatalf("loadRules: %v", err)
	}
	if rules.Hash == 0 {
		t.Fatalf("the rules file has no hash")
	}
	difftest.Assert(t, "rules hash", rules.Hash, setup.Partition.RulesHash)
	difftest.Assert(
		t,
		"restore budget",
		restoreBudget(setup.Partition.Limits.WorstCheckpointBytes()),
		setup.Partition.RestoreBudget,
	)
}

func TestTheProcessorPendingDefaultYieldsToTheEnvironment(t *testing.T) {
	values := map[string]string{
		envPairingMaxPending: "5000",
	}
	cfg, err := loadGraph(processorDefaults(environment(values)))
	if err != nil {
		t.Fatalf("loadGraph: %v", err)
	}
	difftest.Assert(t, "pending", 5000, cfg.Topology.MaxPending)
}

func TestProcessorLagThreshold(t *testing.T) {
	tests := []struct {
		name string
		idle string
		want time.Duration
	}{
		{"the defaults", "", defaultLagSeconds * time.Second},
		{"a longer idle advance", "5m", (defaultLagSeconds - 35 + 300) * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := processorEnvironment(t, nil)
			if tt.idle != "" {
				values[envIdleAdvanceAfter] = tt.idle
			}
			setup, err := loadProcessor(processOf(values), clock.System{})
			if err != nil {
				t.Fatalf("loadProcessor: %v", err)
			}
			observed := observedPartition(&setup.Partition, unstartedConns(t), nil, clock.System{}, nil, nil)
			difftest.Assert(t, "lag", tt.want, observed.Thresholds.WatermarkLag)
		})
	}
}

func TestThePartitionFillsTheSample(t *testing.T) {
	limits := topologytest.Limits()
	builder, err := topology.NewBuilder(&limits, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("builder: %v", err)
	}
	snapshot := builder.Snapshot()
	graph, err := memgraph.New(snapshot)
	if err != nil {
		t.Fatalf("graph: %v", err)
	}
	cfg := partitionConfig{
		Limits: limits,
	}
	observed := observedPartition(&cfg, unstartedConns(t), graph, clock.System{}, nil, nil)
	now := time.Unix(100, 0)
	got := selfalert.Sample{
		Now: now,
	}
	observed.Sample(t.Context(), &got)
	want := selfalert.Sample{
		Now: now,
	}
	fillSample(snapshot, &want)
	difftest.Assert(t, "sample", want, got)
	if observed.StatsGroups == nil || observed.Contributions == nil {
		t.Errorf("the role's partition layer has no stats groups or memory contributions")
	}

	empty := newPartitionUnit(
		&partitionConfig{},
		nil,
		&memgraph.Store{},
		clock.System{},
		nil,
		logtest.Logger(&logtest.Buffer{}),
	)
	untouched := selfalert.Sample{
		Now: now,
	}
	empty.sample(t.Context(), &untouched)
	want = selfalert.Sample{
		Now: now,
	}
	difftest.Assert(t, "sample without a graph", want, untouched)
	if groups := empty.statsGroups(t.Context()); groups != nil {
		t.Errorf("stats groups without a graph = %v, want none", groups)
	}
}

func TestThePartitionStatsReadTheRoleClock(t *testing.T) {
	limits := topologytest.Limits()
	builder, err := topology.NewBuilder(&limits, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("builder: %v", err)
	}
	snapshot := builder.Snapshot()
	snapshot.Watermark = telemetrytest.Epoch()
	snapshot.WatermarkKnown = true
	graph, err := memgraph.New(snapshot)
	if err != nil {
		t.Fatalf("graph: %v", err)
	}
	cfg := partitionConfig{
		Limits: limits,
	}
	part := newPartitionUnit(&cfg, nil, graph, clock.System{}, nil, nil)
	part.pipeline = &processing.Pipeline{}
	now := telemetrytest.Epoch().Add(watermarkBehind)
	part.clock = clocktest.Fixed{
		At: now,
	}
	windows, found := lo.Find(part.statsGroups(t.Context()), func(attr slog.Attr) bool { return attr.Key == "windows" })
	if !found {
		t.Fatalf("the partition stats have no windows group")
	}
	difftest.Assert(t, "windows", windowsGroup(snapshot, now).String(), windows.String())
}

func TestProcessorStopOrderAndReadiness(t *testing.T) {
	cluster := provisionedNATS(t)
	values := processorEnvironment(t, map[string]string{
		envNATSURL: strings.Join(cluster.URLs(), ","),
		envAPIAddr: porttest.Free(t),
	})
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := stackOf(t)(processorStack(&setup, life, logtest.Logger(logs)))
	var down atomic.Bool
	partition := &role.Layers[len(role.Layers)-1]
	partitionReady := partition.Ready
	partition.Ready = func() bool { return !down.Load() && partitionReady() }
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	difftest.Assert(t, "readyz", 200, statusOf(t, setup.Config.APIAddr, readyPath))
	down.Store(true)
	difftest.Assert(t, "readyz while p0 is not ready", 503, statusOf(t, setup.Config.APIAddr, readyPath))
	down.Store(false)
	difftest.Assert(t, "readyz once p0 is ready again", 200, statusOf(t, setup.Config.APIAddr, readyPath))

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	stopped := logtest.Values(logs.All(t, rolestack.EventLayerStopped), "layer")
	difftest.Assert(t, "stop order", []any{"p0", "stats", "conn", "http", "tracing"}, stopped)
	final := logs.All(t, rolestack.EventPipelineStats)
	last := final[len(final)-1]
	missing := lo.Reject(finalStatsKeys, func(key string, _ int) bool { return lo.HasKey(last, key) })
	difftest.Assert(t, "keys missing from the final pipeline.stats", []string{}, missing)
	difftest.Assert(t, "final", true, last["final"])
	logtest.AssertErrors(t, logs)
}

func TestAStandbyProcessorStoppedWhileWaitingForTheLeaseWritesNoFinalStats(t *testing.T) {
	cluster := provisionedNATS(t)
	first := startProcessor(t, cluster.URLs())
	waittest.Eventually(t, "first serving", first.life.Served)
	standby := startProcessor(t, cluster.URLs())
	waittest.Eventually(
		t,
		"standby waiting",
		logtest.LineWith(t, standby.logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease)),
	)

	standby.sig.Send()

	rolestacktest.AssertCode(t, <-standby.done, rolestack.ExitOK, standby.logs)
	logtest.AssertNoLine(t, standby.logs, rolestack.EventPipelineStats)
	first.sig.Send()
	rolestacktest.AssertCode(t, <-first.done, rolestack.ExitOK, first.logs)
}

func startProcessor(t *testing.T, urls []string) *partitionRun {
	t.Helper()
	values := processorEnvironment(t, map[string]string{
		envNATSURL: strings.Join(urls, ","),
		envAPIAddr: porttest.Free(t),
	})
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	run := &partitionRun{
		logs: &logtest.Buffer{},
		sig:  signaltest.NewNotify(),
	}
	run.life = rolestack.NewLifecycle(logtest.Logger(run.logs))
	run.role = stackOf(t)(processorStack(&setup, run.life, logtest.Logger(run.logs)))
	run.done = rolestacktest.Start(t, rolestacktest.With(run.role, run.life, logtest.Logger(run.logs)), run.sig.Context)
	return run
}

const unstartedNATSURL = "nats://127.0.0.1:4222"

func unstartedConns(t *testing.T) *natsunit.Conns {
	t.Helper()
	_, conns := connsOf(t)(natsunit.ConnLayer(&natsunit.ConnConfig{
		NATS:   *rightstest.ConnOptions(t, rights.ProcessorName, unstartedNATSURL),
		Writes: natsunit.PartitionWrites(),
	}, nil))
	return conns
}
