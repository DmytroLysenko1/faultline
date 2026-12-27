package partition

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal/natsjournaltest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/provision"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition/partitiontest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	singleNode          = 1
	partitionP0         = "p0"
	holderSeparator     = "/"
	takeoverDeadline    = 15 * time.Second
	checkpointDeadline  = 15 * time.Second
	finalOnlyInterval   = time.Minute
	shortLeaseAttempt   = 2 * leaseRetryEvery
	shortRestoreBudget  = 2 * time.Second
	firstTrace          = 1
	secondTrace         = 2
	spanID              = 1
	spanName            = "GET /"
	journalPublishLimit = 2 * time.Second
	writeProbeConsumer  = ".zz-probe/absent"
)

type partitionRun struct {
	*partitiontest.Run
	graph *memgraph.Store
	unit  *unit
}

type tuning func(u *unit)

func integrationConfig(t *testing.T) *Config {
	t.Helper()
	config := testConfig(t)
	config.Options.Instance = rightstest.Instance(rights.ProcessorName)
	return config
}

func finalOnlyConfig(t *testing.T) *Config {
	t.Helper()
	config := integrationConfig(t)
	config.Options.CheckpointInterval = finalOnlyInterval
	return config
}

func remindingEveryAttempt(u *unit) {
	u.clock = &clocktest.Shifted{
		Step: rolestack.WaitReportPeriod,
	}
	u.provision = u.provisionWait()
	u.leaseAttempt = shortLeaseAttempt
}

func restoringWithin(budget time.Duration) tuning {
	return func(u *unit) {
		u.restoreBudget = budget
	}
}

func provisionPartition(t *testing.T, config *Config, urls ...string) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	code, err := provision.Run(t.Context(), &provision.Config{
		NATS:       natsunittest.Settings(t, rightstest.ConnOptions(t, rights.ProvisionerName, urls...)),
		Topology:   config.Options.Streams,
		Checkpoint: config.Options.ProvisionCheckpoint(),
		Lease:      config.Options.Lease(logger),
		Logger:     logger,
	})
	if code != rolestack.ExitOK || err != nil {
		t.Fatalf("provision = %d, %v; want %d", code, err, rolestack.ExitOK)
	}
}

func startPartition(t *testing.T, config *Config, urls []string, tunings ...tuning) *partitionRun {
	t.Helper()
	provisionPartition(t, config, urls...)
	return launchPartition(t, config, urls, tunings...)
}

func startPartitionThrough(
	t *testing.T,
	config *Config,
	cluster *natsjstest.Cluster,
	proxy *natsjstest.Proxy,
	tunings ...tuning,
) *partitionRun {
	t.Helper()
	provisionPartition(t, config, cluster.URLs()...)
	return launchPartition(t, config, []string{proxy.URL()}, tunings...)
}

func newRun() *partitionRun {
	return &partitionRun{
		Run:   partitiontest.NewRun(),
		graph: &memgraph.Store{},
	}
}

func launchPartition(t *testing.T, config *Config, urls []string, tunings ...tuning) *partitionRun {
	t.Helper()
	run := newRun()
	conn, conns := connLayer(t, run, urls...)
	run.unit = run.newUnit(config, conns)
	for _, tune := range tunings {
		tune(run.unit)
	}
	run.launch(t, conn, run.unit.layer(), run.tails(t, config, conns))
	return run
}

func (r *partitionRun) tails(t *testing.T, config *Config, conns *natsunit.Conns) rolestack.Layer {
	t.Helper()
	return tailLayer(t, config, conns, r.unit.follow)
}

func tailLayer(
	t *testing.T,
	config *Config,
	conns *natsunit.Conns,
	follow func(*tail.Reading) error,
) rolestack.Layer {
	t.Helper()
	layer, err := natsunit.TailLayer(conns, &natsunit.TailConfig{
		Streams: config.Options.Streams,
		Clock:   config.Clock,
		Follow:  follow,
	})
	if err != nil {
		t.Fatalf("TailLayer: %v", err)
	}
	return layer
}

func countPanic(panicked *atomic.Int64) {
	if recover() != nil {
		panicked.Add(1)
	}
}

func reportsCountingPanics(layer rolestack.Layer, panicked *atomic.Int64) rolestack.Layer {
	sample, groups := layer.Sample, layer.StatsGroups
	layer.Sample = func(ctx context.Context, into *selfalert.Sample) {
		defer countPanic(panicked)
		sample(ctx, into)
	}
	layer.StatsGroups = func(ctx context.Context) []slog.Attr {
		defer countPanic(panicked)
		return groups(ctx)
	}
	return layer
}

func launchReportingPartition(
	t *testing.T,
	config *Config,
	every time.Duration,
	panicked *atomic.Int64,
	urls ...string,
) *partitionRun {
	t.Helper()
	run := newRun()
	conn, conns := connLayer(t, run, urls...)
	run.unit = run.newUnit(config, conns)
	role := rolestacktest.With(&rolestack.Stack{
		StatsInterval: every,
	}, run.Life, logtest.Logger(run.Logs))
	watched := reportsCountingPanics(run.unit.layer(), panicked)
	role.Layers = []rolestack.Layer{conn, role.StatsLayer(), watched, run.tails(t, config, conns)}
	run.Launch(t, role)
	return run
}

func connLayer(t *testing.T, run *partitionRun, urls ...string) (rolestack.Layer, *natsunit.Conns) {
	t.Helper()
	logger := logtest.Logger(run.Logs)
	options := rightstest.ConnOptions(t, rights.ProcessorName, urls...)
	layer, conns, err := natsunit.ConnLayer(&natsunit.ConnConfig{
		NATS:   natsunittest.Settings(t, options),
		Clock:  options.Clock,
		Role:   rights.ProcessorName,
		Writes: natsunit.PartitionWrites(),
		Logger: logger,
	}, run.Life)
	if err != nil {
		t.Fatalf("ConnLayer: %v", err)
	}
	return layer, conns
}

func (r *partitionRun) newUnit(config *Config, source connSource) *unit {
	launched := *config
	launched.Logger = logtest.Logger(r.Logs)
	return newUnit(&launched, source, r.graph, r.Life)
}

func (r *partitionRun) launch(t *testing.T, layers ...rolestack.Layer) {
	t.Helper()
	r.Launch(t, &rolestack.Stack{
		Layers: layers,
	})
}

func (r *partitionRun) reminded(t *testing.T, state rolestack.State, times int) func() bool {
	t.Helper()
	return func() bool {
		lines := r.Logs.All(t, rolestack.EventStillWaiting)
		matching := 0
		for _, line := range lines {
			if line["state"] == string(state) {
				matching++
			}
		}
		return matching >= times
	}
}

func openJournal(t *testing.T, urls ...string) *journal.Journal {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, urls...))
	publisher, err := conn.Publisher(rightstest.Topology())
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	return natsjournaltest.Open(t, publisher, &journal.Options{
		Tenant:         tenanttest.Tenant,
		Topology:       rightstest.Topology(),
		PublishTimeout: journalPublishLimit,
		Clock:          clock.System{},
	})
}

func appendTo(t *testing.T, written *journal.Journal, trace byte) {
	t.Helper()
	if err := written.Append(t.Context(), []span.Span{telemetrytest.Client(t, trace, spanID, spanName, nil)}); err != nil {
		t.Fatalf("append: %v", err)
	}
}

func appendSpan(t *testing.T, trace byte, urls ...string) {
	t.Helper()
	written := openJournal(t, urls...)
	appendTo(t, written, trace)
	if err := written.Close(t.Context()); err != nil {
		t.Fatalf("close journal: %v", err)
	}
}

func appendBroken(t *testing.T, urls ...string) {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, urls...))
	publisher, err := conn.Publisher(rightstest.Topology())
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	if _, err := publisher.Publish(t.Context(), 0, []byte("no record"), "broken"); err != nil {
		t.Fatalf("publish a broken record: %v", err)
	}
}

func servedWithRecords(t *testing.T, run *partitionRun, trace byte, urls ...string) {
	t.Helper()
	waittest.Eventually(t, "serving", run.Life.Served)
	finishesOneMore(t, run, trace, urls...)
	waittest.EventuallyWithin(
		t,
		"replayed",
		checkpointDeadline,
		logtest.LineWith(t, run.Logs, eventFeedReplayed, "partition", partitionP0),
	)
}

func finishesOneMore(t *testing.T, run *partitionRun, trace byte, urls ...string) {
	t.Helper()
	before := run.unit.feed.Stats().DeliveredBatches
	appendSpan(t, trace, urls...)
	waittest.EventuallyWithin(t, "the record is finished", checkpointDeadline, func() bool {
		stats := run.unit.feed.Stats()
		return stats.DeliveredBatches > before && stats.Unreleased() == 0
	})
}

func holderInstance(line map[string]any) string {
	holder, _ := line["holder"].(string)
	instance, _, _ := strings.Cut(holder, holderSeparator)
	return instance
}

func holdFirstSubject(proxy *natsjstest.Proxy, part string) (*natsjstest.HeldFrame, <-chan struct{}) {
	verdict, held := natsjstest.Hold()
	fired := make(chan struct{})
	var once sync.Once
	proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if !touchesBeyondVerify(frame, part) {
			return natsjstest.Forward()
		}
		taken := false
		once.Do(func() {
			taken = true
			close(fired)
		})
		if taken {
			return verdict
		}
		return natsjstest.Forward()
	})
	return held, fired
}

func dropEverySubject(proxy *natsjstest.Proxy, part string) <-chan struct{} {
	fired := make(chan struct{})
	touched := func(frame *natsjstest.Frame) bool {
		return touchesBeyondVerify(frame, part)
	}
	proxy.SilenceWhere(touched, sync.OnceFunc(func() {
		close(fired)
	}))
	return fired
}

func touchesBeyondVerify(frame *natsjstest.Frame, part string) bool {
	verifies := strings.HasPrefix(frame.Subject, natsjstest.StreamInfoAPIPrefix)
	return strings.Contains(frame.Subject, part) && !verifies && !writeProbeFrame(frame)
}

func writeProbeFrame(frame *natsjstest.Frame) bool {
	purge := strings.HasPrefix(frame.Subject, natsjstest.StreamPurgeAPIPrefix)
	return purge || strings.HasSuffix(frame.Subject, writeProbeConsumer)
}
