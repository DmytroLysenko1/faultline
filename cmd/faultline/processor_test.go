package main

import (
	"errors"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition/partitiontest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
)

const (
	longerIdleAdvance = "5m"
	longerIdleAfter   = 5 * time.Minute
)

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
		envCheckpointDir: dir,
		envRecovery:      "discard:p0:none@7",
	}))
	if err != nil {
		t.Fatalf("loadPartition: %v", err)
	}
	want := partition.Options{
		FeedMaxBytes:       defaultFeedMaxBytes,
		CheckpointInterval: defaultCheckpointInterval,
		CheckpointDir:      dir,
		RecoveryEnv:        envRecovery,
	}
	if diff := cmp.Diff(want, cfg, cmpopts.IgnoreFields(partition.Options{}, "Recovery", "SettingEnv")); diff != "" {
		t.Errorf("config (-want +got):\n%s", diff)
	}
	if cfg.Recovery == nil || cfg.Recovery.FirstSeq != 7 {
		t.Errorf("recovery %v, want none@7 of p0", cfg.Recovery)
	}
}

func TestEveryLimitOfACheckpointIsKnownByItsVariable(t *testing.T) {
	cfg, err := loadPartition(environment(map[string]string{
		envCheckpointDir: t.TempDir(),
	}))
	if err != nil {
		t.Fatalf("loadPartition: %v", err)
	}
	want := map[fielderr.Name]string{
		"stream.Size":               "WINDOW_SIZE",
		"stream.Delay":              "WATERMARK_DELAY",
		"stream.AllowedLateness":    "ALLOWED_LATENESS",
		"stream.SlackWindows":       "HORIZON_SLACK_WINDOWS",
		"matcher.TTL":               "PAIRING_TTL",
		"matcher.MaxPending":        "PAIRING_MAX_PENDING",
		"matcher.TombstoneTTL":      "TOMBSTONE_TTL",
		"tombstone.MaxTombstones":   "TOMBSTONE_MAX",
		"traffic.MaxNodes":          "GRAPH_MAX_NODES",
		"traffic.MaxEdges":          "GRAPH_MAX_EDGES",
		"traffic.MaxSeries":         "MAX_SERIES",
		"cardinality.MaxPerService": "MAX_OPERATIONS_PER_SERVICE",
		"sketch.MaxEntries":         "SKETCH_MAX_ENTRIES",
	}

	got := map[fielderr.Name]string{}
	for field := range want {
		got[field] = cfg.SettingEnv[field]
	}

	difftest.Assert(t, "variables of the limits", want, got)
}

func TestTheProcessorCommandRefusesItsConfigWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "no checkpoint directory",
			args: map[string]string{
				envCheckpointDir: "",
			},
			want: "CHECKPOINT_DIR: required",
		},
		{
			name: "a recovery of another partition",
			args: map[string]string{
				envRecovery: "discard:p1:none@0",
			},
			want: "CHECKPOINT_RECOVERY: p1 names another partition",
		},
		{
			name: "a recovery in the wrong form",
			args: map[string]string{
				envRecovery: "discard",
			},
			want: "CHECKPOINT_RECOVERY: must be discard:<partition>:<checkpoint> or discard:<partition>:none@<first_seq>",
		},
		{
			name: "a memory limit below the worst case",
			args: map[string]string{
				envMemoryLimit: "1GiB",
			},
			want: budgetRefusal(t, processorContributions(t, nil), size.GiB),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := processorEnvironment(t, tt.args)
			if values[envCheckpointDir] == "" {
				delete(values, envCheckpointDir)
			}
			assertRefusedWithTheLine(t, commandProcessor, values, tt.want)
		})
	}
}

func processorContributions(t *testing.T, extra map[string]string) []membudget.Contribution {
	t.Helper()
	logger := logtest.Logger(&logtest.Buffer{})
	return stackOf(t)(processorStack(new(processorWith(t, extra)), rolestack.NewLifecycle(logger), logger)).Contributions()
}

func processorAtDefaults(t *testing.T) processorSetup {
	t.Helper()
	return processorWith(t, nil)
}

func processorWith(t *testing.T, extra map[string]string) processorSetup {
	t.Helper()
	setup, err := loadProcessor(processOf(processorEnvironment(t, extra)), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	return setup
}

func budgetRefusal(t *testing.T, parts []membudget.Contribution, limit int64) string {
	t.Helper()
	err := membudget.Check(parts, limit)
	if err == nil {
		t.Fatalf("membudget.Check under %d bytes = nil, want a refusal", limit)
	}
	return fieldRefusal(err).Error()
}

func TestTheProcessorFitsItsMemoryBudgetAtDefaults(t *testing.T) {
	if err := membudget.Check(processorContributions(t, nil), defaultMemoryLimit); err != nil {
		t.Errorf("the processor does not fit the default GOMEMLIMIT: %v", err)
	}
	difftest.Assert(t, "pending", processorMaxPending, processorAtDefaults(t).Partition.Limits.MaxPending)
}

func TestTheProcessorCarriesItsRulesHash(t *testing.T) {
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

func TestTheIdleAdvanceReachesThePartitionOptions(t *testing.T) {
	tests := []struct {
		name string
		args string
		want time.Duration
	}{
		{
			name: "the default",
			want: defaultIdleAdvanceAfter,
		},
		{
			name: "a longer idle advance",
			args: longerIdleAdvance,
			want: longerIdleAfter,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := processorEnvironment(t, nil)
			if tt.args != "" {
				values[envIdleAdvanceAfter] = tt.args
			}
			setup, err := loadProcessor(processOf(values), clock.System{})
			if err != nil {
				t.Fatalf("loadProcessor: %v", err)
			}
			difftest.Assert(t, "idle after", tt.want, setup.Partition.IdleAfter)
		})
	}
}

func TestAProcessingRoleWithoutAPartitionIsNotBuilt(t *testing.T) {
	setup := processorAtDefaults(t)
	logger := logtest.Logger(&logtest.Buffer{})

	stack, err := processingStack(&setup, &processingRole{
		Name:   rights.IngesterName,
		Ingest: noIngest,
	}, rolestack.NewLifecycle(logger), logger)

	if stack != nil || !errors.Is(err, natsunit.ErrFollowMismatch) {
		t.Errorf("a stack is built: %t, err = %v, want none and %v", stack != nil, err, natsunit.ErrFollowMismatch)
	}
}

func TestProcessorStopOrderAndReadiness(t *testing.T) {
	cluster := provisionedNATS(t)
	values := processorEnvironment(t, map[string]string{
		envNATSURL: strings.Join(cluster.URLs(), ","),
		envAPIAddr: porttest.Loopback,
	})
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	role := stackOf(t)(processorStack(&setup, life, logtest.Logger(logs)))
	var down atomic.Bool
	p0Layer := layerNamed(t, role, partitionLayer)
	partitionReady := p0Layer.Ready
	p0Layer.Ready = func() bool {
		return !down.Load() && partitionReady()
	}
	done := rolestacktest.Start(t, rolestacktest.With(role, life, logtest.Logger(logs)), notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	api := apiAddressOf(t, logs)
	difftest.Assert(t, "readyz", 200, statusOf(t, api, connectapi.ReadyPath))
	down.Store(true)
	difftest.Assert(t, "readyz while p0 is not ready", 503, statusOf(t, api, connectapi.ReadyPath))
	down.Store(false)
	difftest.Assert(t, "readyz once p0 is ready again", 200, statusOf(t, api, connectapi.ReadyPath))

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	stopped := logtest.Values(logs.All(t, rolestack.EventLayerStopped), "layer")
	difftest.Assert(t, "stop order", []any{"tails", "p0", "stats", "conn", "http", "tracing"}, stopped)
	final := logs.All(t, rolestack.EventPipelineStats)
	last := final[len(final)-1]
	difftest.Assert(t, "final", true, last["final"])
	logtest.AssertErrors(t, logs)
}

func TestAStandbyProcessorStoppedWhileWaitingForTheLeaseWritesNoFinalStats(t *testing.T) {
	cluster := provisionedNATS(t)
	first := startProcessor(t, cluster.URLs())
	waittest.Eventually(t, "first serving", first.Life.Served)
	standby := startProcessor(t, cluster.URLs())
	waittest.Eventually(
		t,
		"standby waiting",
		logtest.LineWith(t, standby.Logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease)),
	)

	standby.Notify.Send()

	rolestacktest.AssertCode(t, <-standby.Done, rolestack.ExitOK, standby.Logs)
	logtest.AssertNoLine(t, standby.Logs, rolestack.EventPipelineStats)
	first.StopCleanly(t)
}

func startProcessor(t *testing.T, urls []string) *partitiontest.Run {
	t.Helper()
	values := processorEnvironment(t, map[string]string{
		envNATSURL: strings.Join(urls, ","),
		envAPIAddr: porttest.Loopback,
	})
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	run := partitiontest.NewRun()
	run.Launch(t, stackOf(t)(processorStack(&setup, run.Life, logtest.Logger(run.Logs))))
	return run
}
