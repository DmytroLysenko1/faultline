package partition

import (
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/provision"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	singleNode          = 1
	partitionP0         = "p0"
	leaseKeyP0          = "processor.p0"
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
	journalTenant       = "default"
	journalPublishLimit = 2 * time.Second
	streamInfoPrefix    = "$JS.API.STREAM.INFO."
	purgeSubjectPrefix  = "$JS.API.STREAM.PURGE."
	writeProbeConsumer  = ".zz-probe/absent"
)

type partitionRun struct {
	logs  *logtest.Buffer
	life  *rolestack.Lifecycle
	graph *memgraph.Store
	stack *rolestack.Stack
	unit  *unit
	sig   *signaltest.Notify
	done  <-chan rolestack.ExitCode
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
		NATS:       rightstest.ConnOptions(t, rights.ProvisionerName, urls...),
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
	run := &partitionRun{
		logs:  &logtest.Buffer{},
		graph: &memgraph.Store{},
		sig:   signaltest.NewNotify(),
	}
	run.life = rolestack.NewLifecycle(logtest.Logger(run.logs))
	return run
}

func launchPartition(t *testing.T, config *Config, urls []string, tunings ...tuning) *partitionRun {
	t.Helper()
	run := newRun()
	conn, conns := connLayer(t, run, urls...)
	run.unit = run.newUnit(config, conns)
	for _, tune := range tunings {
		tune(run.unit)
	}
	run.launch(t, conn, run.unit.layer())
	return run
}

func connLayer(t *testing.T, run *partitionRun, urls ...string) (rolestack.Layer, *natsunit.Conns) {
	t.Helper()
	logger := logtest.Logger(run.logs)
	options := rightstest.ConnOptions(t, rights.ProcessorName, urls...)
	options.Logger = logger
	layer, conns, err := natsunit.ConnLayer(&natsunit.ConnConfig{
		NATS:   *options,
		Role:   rights.ProcessorName,
		Writes: natsunit.PartitionWrites(),
		Logger: logger,
	}, run.life)
	if err != nil {
		t.Fatalf("ConnLayer: %v", err)
	}
	return layer, conns
}

func (r *partitionRun) newUnit(config *Config, source connSource) *unit {
	launched := *config
	launched.Logger = logtest.Logger(r.logs)
	return newUnit(&launched, source, r.graph, r.life)
}

func (r *partitionRun) launch(t *testing.T, layers ...rolestack.Layer) {
	t.Helper()
	r.stack = &rolestack.Stack{
		Layers: layers,
	}
	r.done = rolestacktest.Start(t, rolestacktest.With(r.stack, r.life, logtest.Logger(r.logs)), r.sig.Context)
}

func (r *partitionRun) stopCleanly(t *testing.T) {
	t.Helper()
	r.sig.Send()
	rolestacktest.AssertCode(t, <-r.done, rolestack.ExitOK, r.logs)
}

func (r *partitionRun) reminded(t *testing.T, state rolestack.State, times int) func() bool {
	t.Helper()
	return func() bool {
		lines := r.logs.All(t, rolestack.EventStillWaiting)
		matching := 0
		for _, line := range lines {
			if line["state"] == string(state) {
				matching++
			}
		}
		return matching >= times
	}
}

func appendSpan(t *testing.T, trace byte, urls ...string) {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, urls...))
	publisher, err := conn.Publisher(rightstest.Topology())
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	written, err := journal.New(publisher, &journal.Options{
		Tenant:         journalTenant,
		Topology:       rightstest.Topology(),
		PublishTimeout: journalPublishLimit,
		Clock:          clock.System{},
	})
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	if err := written.Append(t.Context(), []span.Span{telemetrytest.Client(t, trace, spanID, spanName, nil)}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := written.Close(t.Context()); err != nil {
		t.Fatalf("close journal: %v", err)
	}
}

func servedWithRecords(t *testing.T, run *partitionRun, trace byte, urls ...string) {
	t.Helper()
	waittest.Eventually(t, "serving", run.life.Served)
	appendSpan(t, trace, urls...)
	waittest.EventuallyWithin(
		t,
		"caught up",
		checkpointDeadline,
		logtest.LineWith(t, run.logs, eventFeedCaughtUp, "partition", partitionP0),
	)
}

func leaseBucket(t *testing.T, url string) jetstream.KeyValue {
	t.Helper()
	kv, err := natsjstest.JetStream(t, url).KeyValue(t.Context(), lease.Bucket)
	if err != nil {
		t.Fatalf("lease bucket: %v", err)
	}
	return kv
}

func leaseKeyExists(t *testing.T, url string) bool {
	t.Helper()
	_, err := leaseBucket(t, url).Get(t.Context(), leaseKeyP0)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		t.Fatalf("get lease key: %v", err)
	}
	return true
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
	verifies := strings.HasPrefix(frame.Subject, streamInfoPrefix)
	return strings.Contains(frame.Subject, part) && !verifies && !writeProbeFrame(frame)
}

func writeProbeFrame(frame *natsjstest.Frame) bool {
	return strings.HasPrefix(frame.Subject, purgeSubjectPrefix) || strings.HasSuffix(frame.Subject, writeProbeConsumer)
}
