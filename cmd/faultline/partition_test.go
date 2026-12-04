package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/provision"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	testFeedBytes       = 64 << 20
	testIdleAfter       = 200 * time.Millisecond
	testCheckpointEvery = time.Second
	leaseKeyP0          = "processor.p0"
	takeoverDeadline    = 15 * time.Second
	checkpointDeadline  = 15 * time.Second
	leaseLossDeadline   = 40 * time.Second
	changedMaxNodes     = 99
	laterEpoch          = 1000
	heldPointerWindow   = time.Second
	driftDeadline       = 10 * time.Second
	shortRestoreBudget  = 2 * time.Second
	finalOnlyInterval   = time.Minute
	abandonedStopBudget = time.Second
	stageServing        = "serving"
)

type partitionRun struct {
	logs  *logtest.Buffer
	life  *rolestack.Lifecycle
	graph *memgraph.Store
	role  *rolestack.Stack
	unit  *partitionUnit
	sig   *signaltest.Notify
	done  <-chan rolestack.ExitCode
}

func testPartitionConfig(t *testing.T) *partitionConfig {
	t.Helper()
	limits := topologytest.Limits()
	return &partitionConfig{
		Instance:           processorInstance,
		Streams:            testTopology(),
		Limits:             limits,
		RestoreBudget:      restoreBudget(limits.WorstCheckpointBytes()),
		FeedMaxBytes:       testFeedBytes,
		IdleAfter:          testIdleAfter,
		CheckpointInterval: testCheckpointEvery,
		CheckpointDir:      t.TempDir(),
	}
}

func provisionPartition(t *testing.T, cfg *partitionConfig, urls ...string) {
	t.Helper()
	config := provisionConfig(natsSetup(t, rights.ProvisionerName, urls...), cfg, clock.System{}, slog.New(slog.DiscardHandler))
	if code, err := provision.Run(t.Context(), config); code != rolestack.ExitOK || err != nil {
		t.Fatalf("provision = %d, %v; want %d", code, err, rolestack.ExitOK)
	}
}

func startPartition(t *testing.T, cfg *partitionConfig, urls ...string) *partitionRun {
	t.Helper()
	provisionPartition(t, cfg, urls...)
	return launchPartition(t, cfg, urls...)
}

func startPartitionThrough(
	t *testing.T,
	cfg *partitionConfig,
	cluster *natsjstest.Cluster,
	proxy *natsjstest.Proxy,
) *partitionRun {
	t.Helper()
	provisionPartition(t, cfg, cluster.URLs()...)
	return launchPartition(t, cfg, proxy.URL())
}

func launchPartition(t *testing.T, cfg *partitionConfig, urls ...string) *partitionRun {
	t.Helper()
	run := &partitionRun{
		logs:  &logtest.Buffer{},
		graph: &memgraph.Store{},
		sig:   signaltest.NewNotify(),
	}
	run.life = rolestack.NewLifecycle(logtest.Logger(run.logs))
	conn, conns := connsOf(t)(connLayer(
		natsSetup(t, rights.ProcessorName, urls...),
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		run.life,
		logtest.Logger(run.logs),
	))
	partition, unit := partitionLayer(cfg, conns, run.graph, clock.System{}, run.life, logtest.Logger(run.logs))
	run.unit = unit
	run.role = &rolestack.Stack{
		Layers: []rolestack.Layer{
			conn,
			partition,
		},
	}
	run.done = rolestacktest.Start(t, rolestacktest.With(run.role, run.life, logtest.Logger(run.logs)), run.sig.Context)
	return run
}

func (r *partitionRun) stopCleanly(t *testing.T) {
	t.Helper()
	r.sig.Send()
	rolestacktest.AssertCode(t, <-r.done, rolestack.ExitOK, r.logs)
}

func appendSpans(t *testing.T, urls ...string) {
	t.Helper()
	publisher, err := dialTest(t, urls...).Publisher(testTopology())
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	written, err := journal.New(publisher, testJournalOptions())
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	if err := written.Append(t.Context(), []span.Span{telemetrytest.Client(t, 1, 1, "GET /", nil)}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := written.Close(t.Context()); err != nil {
		t.Fatalf("close journal: %v", err)
	}
}

func servedWithRecords(t *testing.T, run *partitionRun, urls ...string) {
	t.Helper()
	waittest.Eventually(t, "serving", run.life.Served)
	appendSpans(t, urls...)
	waittest.EventuallyWithin(
		t,
		"caught up",
		checkpointDeadline,
		logtest.LineWith(t, run.logs, eventFeedCaughtUp, "partition", "p0"),
	)
}

func leaseKeyExists(t *testing.T, url string) bool {
	t.Helper()
	kv, err := natsjstest.JetStream(t, url).KeyValue(t.Context(), lease.Bucket)
	if err != nil {
		t.Fatalf("lease bucket: %v", err)
	}
	_, err = kv.Get(t.Context(), leaseKeyP0)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		t.Fatalf("get lease key: %v", err)
	}
	return true
}

func TestAPartitionServesAndReleasesItsLeaseOnSigterm(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	run := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(t, "serving", run.life.Served)
	if _, err := run.graph.Latest(t.Context()); err != nil {
		t.Errorf("graph after serving: %v, want the restored snapshot", err)
	}
	if !run.role.Layers[1].Ready() {
		t.Errorf("partition not ready while serving")
	}

	run.stopCleanly(t)

	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, run.logs))
	difftest.Assert(t, "stops", []string{"layer_stopped p0", "layer_stopped conn"}, rolestacktest.StopLines(t, run.logs))
	resumed := run.logs.Event(t, eventFeedResumed)
	got := lo.PickByKeys(resumed, []string{"partition", "found"})
	difftest.Assert(t, "feed_resumed", map[string]any{
		"partition": "p0",
		"found":     false,
	}, got)
	for _, event := range []string{eventFeedUnprocessed, eventCheckpointStopped} {
		if run.logs.Event(t, event)["partition"] != "p0" {
			t.Errorf("no %s line of p0:\n%s", event, run.logs.String())
		}
	}
	difftest.Assert(t, "unprocessed batches", float64(0), run.logs.Event(t, eventFeedUnprocessed)["batches"])
	logtest.AssertErrors(t, run.logs)
	if leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("lease key %s still held after a clean stop", leaseKeyP0)
	}
}

func finalOnlyConfig(t *testing.T) *partitionConfig {
	t.Helper()
	cfg := testPartitionConfig(t)
	cfg.CheckpointInterval = finalOnlyInterval
	return cfg
}

func TestProcessorStopWritesAFinalCheckpointAndTheNextStartResumesFromIt(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := finalOnlyConfig(t)
	first := startPartition(t, cfg, cluster.URLs()...)
	servedWithRecords(t, first, cluster.URLs()...)
	first.stopCleanly(t)
	stopped := first.logs.Event(t, eventCheckpointStopped)
	if through, _ := stopped["committed_through"].(float64); through == 0 {
		t.Fatalf("checkpoint.stopped %v, want a committed position", stopped)
	}

	second := startPartition(t, cfg, cluster.URLs()...)
	waittest.Eventually(t, "serving again", second.life.Served)
	second.stopCleanly(t)

	resumed := second.logs.Event(t, eventFeedResumed)
	if resumed["found"] != true || resumed["after"] == float64(0) {
		t.Errorf("second feed_resumed %v, want the final checkpoint found", resumed)
	}
}

func TestASecondProcessorWaitsForTheLeaseAndTakesOver(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	first := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(t, "first serving", first.life.Served)
	second := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(
		t,
		"second waiting",
		logtest.LineWith(t, second.logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease)),
	)
	time.Sleep(2 * leaseRetryEvery)
	if second.life.Served() {
		t.Fatalf("second processor serves while the first holds the lease")
	}

	first.stopCleanly(t)
	waittest.EventuallyWithin(t, "second serving after the release", takeoverDeadline, second.life.Served)
	second.stopCleanly(t)

	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "second timeline", want, rolestacktest.Timeline(t, second.logs))
	logtest.AssertErrors(t, second.logs)
}

func TestASignalWhileWaitingForTheLeaseIsCodeZero(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	first := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(t, "first serving", first.life.Served)
	second := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(
		t,
		"second waiting",
		logtest.LineWith(t, second.logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease)),
	)
	time.Sleep(2 * leaseRetryEvery)

	second.stopCleanly(t)

	difftest.Assert(t, "stage", "p0/acquire", second.logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, second.logs, rolestack.EventLayerStopFailed)
	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the waiting processor's stop released the first processor's lease")
	}
	first.stopCleanly(t)
}

func TestAnIncompatibleCheckpointFailsClosedAndItsHintDiscardsIt(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := testPartitionConfig(t)
	first := startPartition(t, cfg, cluster.URLs()...)
	servedWithRecords(t, first, cluster.URLs()...)
	first.stopCleanly(t)

	changed := testPartitionConfig(t)
	changed.Limits.MaxNodes = changedMaxNodes
	refused := startPartition(t, changed, cluster.URLs()...)
	rolestacktest.AssertCode(t, <-refused.done, rolestack.ExitFailure, refused.logs)
	failed := refused.logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	if failed["stage"] != "p0/resume" || failed["discardable"] != true ||
		!strings.HasPrefix(hint, envCheckpointRecovery+"=discard:p0:") {
		t.Fatalf("restore_failed %v, want a discardable failure with its hint", failed)
	}
	logtest.AssertErrors(t, refused.logs, eventRestoreFailed)
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "waiting_lease", "restoring", "aborting", "stopped"},
		rolestacktest.Timeline(t, refused.logs))

	target, err := parseRecovery(strings.TrimPrefix(hint, envCheckpointRecovery+"="), 0)
	if err != nil {
		t.Fatalf("parse the hint %q: %v", hint, err)
	}
	changed.Recovery = target
	discarded := startPartition(t, changed, cluster.URLs()...)
	waittest.Eventually(t, "serving after the discard", discarded.life.Served)
	discarded.stopCleanly(t)
	discarded.logs.Event(t, eventCheckpointDiscarded)
	logtest.AssertNoLine(t, discarded.logs, eventRecoveryUnused)
	logtest.AssertErrors(t, discarded.logs)
}

func TestARecoveryTargetLeftAfterItsDiscardOnlyWarns(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := testPartitionConfig(t)
	target := processing.DiscardTarget{
		FirstSeq: 1,
	}
	cfg.Recovery = &target
	run := startPartition(t, cfg, cluster.URLs()...)
	waittest.Eventually(t, "serving", run.life.Served)
	run.stopCleanly(t)
	difftest.Assert(t, "target", formatRecovery(target), run.logs.Event(t, eventRecoveryUnused)["target"])
	logtest.AssertErrors(t, run.logs)
}

func TestALeaseLostWhileServingStopsWithCodeOneAndOneError(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the lease TTL")
	}
	cluster := startNATS(t, singleNATSNode)
	run := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(t, "serving", run.life.Served)
	kv, err := natsjstest.JetStream(t, cluster.URLs()[0]).KeyValue(t.Context(), lease.Bucket)
	if err != nil {
		t.Fatalf("lease bucket: %v", err)
	}
	if _, err := kv.Put(t.Context(), leaseKeyP0, []byte("intruder/1")); err != nil {
		t.Fatalf("take the key: %v", err)
	}
	waittest.EventuallyWithin(t, "ready drops", leaseLossDeadline, func() bool {
		return !run.role.Layers[1].Ready()
	})

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	lost := run.logs.Event(t, rolestack.EventLeaseLost)
	if lost["partition"] != "p0" || lost["stage"] != stageServing ||
		!strings.Contains(lost["error"].(string), "partition lease lost") {
		t.Errorf("lease.lost %v, want p0 lost while serving", lost)
	}
}

func TestTheWaitRemindersCarryTheirLevel(t *testing.T) {
	logs := &logtest.Buffer{}
	began := time.Now().Add(-2 * rolestack.WaitReportPeriod)
	streams := rolestack.NewStreamWait(rolestack.NoHint)
	quiet := logtest.Logger(&logtest.Buffer{})
	streamwait.Waits(rolestack.NewLifecycle(quiet), quiet, clock.System{}).Keep(
		t.Context(),
		streams,
		streamwait.ReasonStreamsNotReady,
		errA,
	)
	streams.Began, streams.Next = began, began
	for _, wait := range []*rolestack.Reminder{&newLeaseWait(began, "p0").Reminder, &streams.Reminder} {
		if wait.Next.After(time.Now()) {
			wait.Next = began
		}
		wait.Remind(t.Context(), logtest.Logger(logs), time.Now())
	}
	got := logtest.Picked(logs.All(t, rolestack.EventStillWaiting), "state", "level")
	want := []map[string]any{
		{
			"state": string(rolestack.StateWaitingLease),
			"level": logtest.LevelInfo,
		},
		{
			"state": string(rolestack.StateWaitingStreams),
			"level": logtest.LevelWarn,
		},
	}
	difftest.Assert(t, "reminders", want, got)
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

func TestASignalWhileRestoringReleasesTheLeaseAndExitsZero(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	held, fired := holdFirstSubject(proxy, checkpoint.PointerBucket)
	t.Cleanup(held.Release)
	run := startPartitionThrough(t, testPartitionConfig(t), cluster, proxy)
	<-fired
	waittest.Eventually(
		t,
		"restoring",
		logtest.LineWith(t, run.logs, rolestack.EventState, "state", string(rolestack.StateRestoring)),
	)

	run.stopCleanly(t)

	stage, _ := run.logs.Event(t, rolestack.EventStartCanceled)["stage"].(string)
	if !strings.HasPrefix(stage, "p0/") {
		t.Errorf("start_canceled stage %q, want a restore step of p0", stage)
	}
	logtest.AssertNoLine(t, run.logs, rolestack.EventLayerStopFailed)
	if leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("lease key %s still held after a signal while restoring", leaseKeyP0)
	}
}

func TestAPointerTakenByALaterEpochStopsTheStoreAsALostLease(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	run := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	servedWithRecords(t, run, cluster.URLs()...)
	part := run.unit
	waittest.EventuallyWithin(t, "a committed checkpoint", checkpointDeadline, func() bool {
		return part.store.Stats().Committed > 0
	})
	pointers, err := natsjstest.JetStream(t, cluster.URLs()[0]).KeyValue(t.Context(), checkpoint.PointerBucket)
	if err != nil {
		t.Fatalf("pointer bucket: %v", err)
	}
	entry, err := pointers.Get(t.Context(), "p0")
	if err != nil {
		t.Fatalf("pointer: %v", err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value(), &value); err != nil {
		t.Fatalf("decode the pointer: %v", err)
	}
	value["epoch"] = laterEpoch
	taken, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode the pointer: %v", err)
	}
	if _, err := pointers.Put(t.Context(), "p0", taken); err != nil {
		t.Fatalf("take the pointer: %v", err)
	}
	appendSpans(t, cluster.URLs()...)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	difftest.Assert(t, "lost", map[string]any{
		"partition": "p0",
		"stage":     stageServing,
	},
		lo.PickByKeys(run.logs.Event(t, rolestack.EventLeaseLost), []string{"partition", "stage"}))
	exit := run.logs.Event(t, rolestack.EventComponentExit)
	difftest.Assert(t, "exit", map[string]any{
		"component": "p0/checkpoint",
		"followup":  true,
	},
		lo.PickByKeys(exit, []string{"component", "followup"}))
}

func TestTheLeaseOutlivesAHeldFinalCheckpoint(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	run := startPartition(t, finalOnlyConfig(t), proxy.URL())
	servedWithRecords(t, run, cluster.URLs()...)
	held, fired := holdFirstSubject(proxy, checkpoint.PointerBucket)
	t.Cleanup(held.Release)

	run.sig.Send()
	<-fired
	time.Sleep(heldPointerWindow)

	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the lease key went away while the final checkpoint of the stopping partition was still held (R1)")
	}
	held.Release()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
}

func TestTheNextStartDoesNotReadWhatTheCheckpointCovers(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := finalOnlyConfig(t)
	first := startPartition(t, cfg, cluster.URLs()...)
	servedWithRecords(t, first, cluster.URLs()...)
	first.stopCleanly(t)

	second := startPartition(t, cfg, cluster.URLs()...)
	waittest.Eventually(t, "serving again", second.life.Served)
	time.Sleep(3 * catchUpPoll)
	second.stopCleanly(t)

	logtest.AssertNoLine(t, second.logs, eventFeedCaughtUp)
}

func TestALeaseBucketThatDriftedFailsTheStartInsteadOfWaiting(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := testPartitionConfig(t)
	provisionPartition(t, cfg, cluster.URLs()...)
	inspector := natsjstest.JetStream(t, cluster.URLs()[0])
	if err := inspector.DeleteKeyValue(t.Context(), lease.Bucket); err != nil {
		t.Fatalf("delete the lease bucket: %v", err)
	}
	_, err := inspector.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:  lease.Bucket,
		TTL:     leaseTTL,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("create a drifted bucket: %v", err)
	}
	run := launchPartition(t, cfg, cluster.URLs()...)
	select {
	case code := <-run.done:
		rolestacktest.AssertCode(t, code, rolestack.ExitConfig, run.logs)
	case <-time.After(driftDeadline):
		run.sig.Send()
		<-run.done
		t.Fatalf("a drifted lease bucket was read as waiting for the lease")
	}
	drift := run.logs.Event(t, topologyDriftEvent)
	difftest.Assert(t, "stage", "p0/acquire", drift["stage"])
	if diff, _ := drift["diff"].(string); !strings.Contains(diff, "storage Memory") {
		t.Errorf("topology_drift diff = %q, want the memory storage named", diff)
	}
	logtest.AssertErrors(t, run.logs, topologyDriftEvent)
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

func TestARestoreThatOutlivesItsBudgetFailsWithTheBudgetCause(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	fired := dropEverySubject(proxy, checkpoint.PointerBucket)
	cfg := testPartitionConfig(t)
	cfg.RestoreBudget = shortRestoreBudget
	run := startPartitionThrough(t, cfg, cluster, proxy)
	<-fired

	select {
	case code := <-run.done:
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, run.logs)
	case <-time.After(shortRestoreBudget + takeoverDeadline):
		run.sig.Send()
		<-run.done
		t.Fatalf("restore still runs past its budget of %v", shortRestoreBudget)
	}
	failed := logtest.ErrorLines(t, run.logs)
	if len(failed) != 1 || !strings.Contains(fmt.Sprint(failed[0]), errRestoreTimeout.Error()) {
		t.Errorf("error lines %v, want one naming the restore budget", failed)
	}
}

func TestAStaleRecoveryTargetKeepsTheCauseAndADiscardableHint(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	first := startPartition(t, finalOnlyConfig(t), cluster.URLs()...)
	servedWithRecords(t, first, cluster.URLs()...)
	first.stopCleanly(t)

	changed := testPartitionConfig(t)
	changed.Limits.MaxNodes = changedMaxNodes
	changed.Recovery = &processing.DiscardTarget{
		Checkpoint: testCheckpointName,
	}
	refused := startPartition(t, changed, cluster.URLs()...)
	rolestacktest.AssertCode(t, <-refused.done, rolestack.ExitFailure, refused.logs)

	failed := refused.logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	cause, _ := failed["cause"].(string)
	if failed["discardable"] != true || hint == "" || strings.HasSuffix(hint, testCheckpointName) {
		t.Errorf("restore_failed %v, want discardable with a hint naming the current checkpoint", failed)
	}
	if !strings.Contains(cause, processing.ErrCheckpointUnusable.Error()) {
		t.Errorf("cause %q lost why the checkpoint cannot start the partition", cause)
	}
	logtest.AssertErrors(t, refused.logs, eventRestoreFailed)
}

func TestAWaitingProcessorRemindsAtInfoWithTheHolder(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one report period")
	}
	cluster := startNATS(t, singleNATSNode)
	first := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.Eventually(t, "first serving", first.life.Served)
	second := startPartition(t, testPartitionConfig(t), cluster.URLs()...)
	waittest.EventuallyWithin(t, "still_waiting", rolestack.WaitReportPeriod+takeoverDeadline,
		logtest.LineWith(t, second.logs, rolestack.EventStillWaiting, "state", string(rolestack.StateWaitingLease)))
	second.stopCleanly(t)
	first.stopCleanly(t)

	line := second.logs.Event(t, rolestack.EventStillWaiting)
	holder, _ := line["holder"].(string)
	if line["level"] != logtest.LevelInfo || line["partition"] != "p0" || !strings.HasPrefix(holder, processorInstance+"/") {
		t.Errorf("still_waiting %v, want INFO with p0 and the holder", line)
	}
}

func TestAnUnreachableLeaseBucketWarnsWithItsLastError(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one report period")
	}
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, lease.Bucket)
	run := startPartitionThrough(t, testPartitionConfig(t), cluster, proxy)
	waittest.EventuallyWithin(t, "still_waiting", rolestack.WaitReportPeriod+takeoverDeadline,
		logtest.LineWith(t, run.logs, rolestack.EventStillWaiting, "state", string(rolestack.StateWaitingLease)))
	run.stopCleanly(t)

	line := run.logs.Event(t, rolestack.EventStillWaiting)
	if _, named := line["last_error"]; line["level"] != logtest.LevelWarn || !named {
		t.Errorf("still_waiting %v, want WARN with last_error", line)
	}
}

func TestAPointerThatCannotBeReadIsNotDiscardable(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, "GET.KV_"+checkpoint.PointerBucket)
	cfg := testPartitionConfig(t)
	cfg.RestoreBudget = shortRestoreBudget
	run := startPartitionThrough(t, cfg, cluster, proxy)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)

	failed := run.logs.Event(t, eventRestoreFailed)
	if _, hinted := failed["hint"]; failed["stage"] != "p0/resume" || failed["discardable"] != false || hinted {
		t.Errorf("restore_failed %v, want p0/resume, not discardable and no hint", failed)
	}
	logtest.AssertErrors(t, run.logs, eventRestoreFailed)
}

type recordedSever struct {
	severableConns
	events *logtest.EventLog
}

func (r recordedSever) Sever(ctx context.Context) error {
	r.events.Add("sever")
	return r.severableConns.Sever(ctx)
}

type recordedStop struct {
	rolestack.Unit
	events *logtest.EventLog
	name   string
	hold   <-chan struct{}
	done   chan struct{}
	err    error
}

func (r *recordedStop) Stop(ctx context.Context) error {
	r.events.Add(r.name + " stop")
	if r.hold != nil {
		<-r.hold
	}
	r.err = r.Unit.Stop(ctx)
	r.events.Add(r.name + " stopped")
	close(r.done)
	return r.err
}

func TestAnAbandonedPartitionStopToleratesTheClosedConnection(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	cfg := finalOnlyConfig(t)
	provisionPartition(t, cfg, cluster.URLs()...)
	run := &partitionRun{
		logs:  &logtest.Buffer{},
		graph: &memgraph.Store{},
		sig:   signaltest.NewNotify(),
	}
	events := &logtest.EventLog{}
	run.life = rolestack.NewLifecycle(logtest.Logger(run.logs))
	setup := natsSetup(t, rights.ProcessorName, cluster.URLs()...)
	conn, conns := connsOf(t)(connLayer(
		setup,
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		run.life,
		logtest.Logger(run.logs),
	))
	source := recordedSever{
		severableConns: conns,
		events:         events,
	}
	partition, unit := partitionLayer(cfg, source, run.graph, clock.System{}, run.life, logtest.Logger(run.logs))
	run.unit = unit
	closed := &recordedStop{
		Unit:   conn.Unit,
		events: events,
		name:   "conn",
		done:   make(chan struct{}),
	}
	conn.Unit = closed
	abandoned := &recordedStop{
		Unit:   partition.Unit,
		events: events,
		name:   "p0",
		hold:   closed.done,
		done:   make(chan struct{}),
	}
	partition.Unit = abandoned
	partition.StopBudget = abandonedStopBudget
	run.role = &rolestack.Stack{
		Layers: []rolestack.Layer{
			conn,
			partition,
		},
	}
	run.done = rolestacktest.Start(t, rolestacktest.With(run.role, run.life, logtest.Logger(run.logs)), run.sig.Context)
	servedWithRecords(t, run, cluster.URLs()...)

	run.sig.Send()

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	<-abandoned.done
	if !errors.Is(abandoned.err, ctxtime.ErrStepAbandoned) {
		t.Errorf("the abandoned stop = %v, want its store step abandoned", abandoned.err)
	}
	want := []string{"p0 stop", "conn stop", "conn stopped", "sever", "p0 stopped"}
	difftest.Assert(t, "order", want, events.List())
	failed := logtest.Values(run.logs.All(t, rolestack.EventLayerStopFailed), "layer")
	difftest.Assert(t, "layer_stop_failed", []any{"p0"}, failed)
	logtest.AssertErrors(t, run.logs, rolestack.EventStopFailed)
	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the lease key went away, want it severed rather than released")
	}
}
