package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	leaseLossDeadline   = 40 * time.Second
	changedMaxNodes     = 99
	laterEpoch          = 1000
	abandonedStopBudget = time.Second
	remindersWhileHeld  = 2
	firstReminder       = 1
	partitionLayer      = 1
	readAfterResume     = 2
	intruderHolder      = "intruder/1"
	recoveryPrefix      = EnvRecovery + "="
	discardHintPrefix   = recoveryPrefix + "discard:p0:"
	acquireStage        = "p0/acquire"
	stepPrefix          = "p0/"
	checkpointComponent = "p0/checkpoint"
	leaseLostCause      = "partition lease lost"
	pointerEpochField   = "epoch"
)

func TestAPartitionServesAndReleasesItsLeaseOnSigterm(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.life.Served)
	if _, err := run.graph.Latest(t.Context()); err != nil {
		t.Errorf("graph after serving: %v, want the restored snapshot", err)
	}
	if !run.stack.Layers[partitionLayer].Ready() {
		t.Errorf("partition not ready while serving")
	}

	run.stopCleanly(t)

	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, run.logs))
	difftest.Assert(t, "stops", []string{"layer_stopped p0", "layer_stopped conn"}, rolestacktest.StopLines(t, run.logs))
	difftest.Assert(t, "feed_resumed", map[string]any{
		"partition": "p0",
		"found":     false,
	}, lo.PickByKeys(run.logs.Event(t, eventFeedResumed), []string{"partition", "found"}))
	difftest.Assert(t, "feed_unprocessed", map[string]any{
		"partition": "p0",
		"batches":   float64(0),
	}, lo.PickByKeys(run.logs.Event(t, eventFeedUnprocessed), []string{"partition", "batches"}))
	difftest.Assert(t, "checkpoint.stopped", "p0", run.logs.Event(t, eventCheckpointStopped)["partition"])
	logtest.AssertErrors(t, run.logs)
	if leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("lease key %s still held after a clean stop", leaseKeyP0)
	}
}

func TestTheNextStartResumesFromTheFinalCheckpointAndDoesNotRereadWhatItCovers(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := finalOnlyConfig(t)
	first := startPartition(t, config, cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.stopCleanly(t)
	if through, _ := first.logs.Event(t, eventCheckpointStopped)["committed_through"].(float64); through == 0 {
		t.Fatalf("checkpoint.stopped %v, want a committed position", first.logs.Event(t, eventCheckpointStopped))
	}

	second := startPartition(t, config, cluster.URLs())
	servedWithRecords(t, second, secondTrace, cluster.URLs()...)
	read := second.unit.feed.Stats().Read
	second.stopCleanly(t)

	difftest.Assert(t, "records read after the resume", uint64(readAfterResume), read)
	resumed := second.logs.Event(t, eventFeedResumed)
	if resumed["found"] != true || resumed["after"] == float64(0) {
		t.Errorf("second feed_resumed %v, want the final checkpoint found", resumed)
	}
}

func TestASecondPartitionRemindsWithTheHolderWhileWaitingAndTakesOverOnRelease(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "first serving", first.life.Served)
	second := startPartition(t, integrationConfig(t), cluster.URLs(), remindingEveryAttempt)
	waittest.EventuallyWithin(
		t,
		"reminders while the first holds the lease",
		takeoverDeadline,
		second.reminded(t, rolestack.StateWaitingLease, remindersWhileHeld),
	)
	if second.life.Served() {
		t.Fatalf("second processor serves while the first holds the lease")
	}
	reminders := lo.Map(second.logs.All(t, rolestack.EventStillWaiting), func(line map[string]any, _ int) map[string]any {
		return map[string]any{
			"level":     line["level"],
			"partition": line["partition"],
			"holder":    holderInstance(line),
		}
	})

	first.stopCleanly(t)
	waittest.EventuallyWithin(t, "second serving after the release", takeoverDeadline, second.life.Served)
	second.stopCleanly(t)

	held := map[string]any{
		"level":     logtest.LevelInfo,
		"partition": "p0",
		"holder":    rightstest.Instance(rights.ProcessorName),
	}
	difftest.Assert(t, "reminders", []map[string]any{held, held}, reminders[:remindersWhileHeld])
	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "second timeline", want, rolestacktest.Timeline(t, second.logs))
	logtest.AssertErrors(t, second.logs)
}

func TestASignalWhileWaitingForTheLeaseIsCodeZero(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "first serving", first.life.Served)
	second := startPartition(t, integrationConfig(t), cluster.URLs(), remindingEveryAttempt)
	waittest.EventuallyWithin(
		t,
		"second waiting",
		takeoverDeadline,
		second.reminded(t, rolestack.StateWaitingLease, firstReminder),
	)

	second.stopCleanly(t)

	difftest.Assert(t, "stage", acquireStage, second.logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, second.logs, rolestack.EventLayerStopFailed)
	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the waiting processor's stop released the first processor's lease")
	}
	first.stopCleanly(t)
}

func TestAnIncompatibleCheckpointFailsClosedAndItsHintDiscardsIt(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.stopCleanly(t)

	changed := integrationConfig(t)
	changed.Options.Limits.MaxNodes = changedMaxNodes
	refused := startPartition(t, changed, cluster.URLs())
	rolestacktest.AssertCode(t, <-refused.done, rolestack.ExitFailure, refused.logs)
	failed := refused.logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	if failed["stage"] != resumeStage || failed["discardable"] != true || !strings.HasPrefix(hint, discardHintPrefix) {
		t.Fatalf("restore_failed %v, want a discardable failure with its hint", failed)
	}
	logtest.AssertErrors(t, refused.logs, eventRestoreFailed)
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "waiting_lease", "restoring", "aborting", "stopped"},
		rolestacktest.Timeline(t, refused.logs))

	target, err := parseRecovery(strings.TrimPrefix(hint, recoveryPrefix), 0)
	if err != nil {
		t.Fatalf("parse the hint %q: %v", hint, err)
	}
	changed.Options.Recovery = target
	discarded := startPartition(t, changed, cluster.URLs())
	waittest.Eventually(t, "serving after the discard", discarded.life.Served)
	discarded.stopCleanly(t)
	discarded.logs.Event(t, eventCheckpointDiscarded)
	logtest.AssertNoLine(t, discarded.logs, eventRecoveryUnused)
	logtest.AssertErrors(t, discarded.logs)
}

func TestARecoveryTargetLeftAfterItsDiscardOnlyWarns(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	target := processing.DiscardTarget{
		FirstSeq: 1,
	}
	config.Options.Recovery = &target
	run := startPartition(t, config, cluster.URLs())
	waittest.Eventually(t, "serving", run.life.Served)
	run.stopCleanly(t)
	difftest.Assert(t, "target", formatRecovery(target), run.logs.Event(t, eventRecoveryUnused)["target"])
	logtest.AssertErrors(t, run.logs)
}

func TestAPipelineExitWhileServingIsCodeOneAndAborting(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.life.Served)

	run.unit.feed.Close()

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	if !slices.Contains(rolestacktest.Timeline(t, run.logs), string(rolestack.StateAborting)) {
		t.Errorf("timeline %v has no %s", rolestacktest.Timeline(t, run.logs), rolestack.StateAborting)
	}
	exits := logtest.Picked(run.logs.All(t, rolestack.EventComponentExit), "level", "component")
	want := []map[string]any{
		{
			"level":     logtest.LevelError,
			"component": "p0/pipeline",
		},
	}
	difftest.Assert(t, "component exits", want, exits)
}

func TestALeaseLostWhileServingStopsWithCodeOneAndOneError(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the lease TTL")
	}
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.life.Served)
	if _, err := leaseBucket(t, cluster.URLs()[0]).Put(t.Context(), leaseKeyP0, []byte(intruderHolder)); err != nil {
		t.Fatalf("take the key: %v", err)
	}
	waittest.EventuallyWithin(t, "ready drops", leaseLossDeadline, func() bool {
		return !run.stack.Layers[partitionLayer].Ready()
	})

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	lost := run.logs.Event(t, rolestack.EventLeaseLost)
	cause, _ := lost["error"].(string)
	if lost["partition"] != "p0" || lost["stage"] != servingStage || !strings.Contains(cause, leaseLostCause) {
		t.Errorf("lease.lost %v, want p0 lost while serving", lost)
	}
}

func TestASignalWhileRestoringReleasesTheLeaseAndExitsZero(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	held, fired := holdFirstSubject(proxy, checkpoint.PointerBucket)
	t.Cleanup(held.Release)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy)
	<-fired
	waittest.Eventually(
		t,
		"restoring",
		logtest.LineWith(t, run.logs, rolestack.EventState, "state", string(rolestack.StateRestoring)),
	)

	run.stopCleanly(t)

	stage, _ := run.logs.Event(t, rolestack.EventStartCanceled)["stage"].(string)
	if !strings.HasPrefix(stage, stepPrefix) {
		t.Errorf("start_canceled stage %q, want a restore step of p0", stage)
	}
	logtest.AssertNoLine(t, run.logs, rolestack.EventLayerStopFailed)
	if leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("lease key %s still held after a signal while restoring", leaseKeyP0)
	}
}

func takePointer(t *testing.T, url string) {
	t.Helper()
	pointers, err := natsjstest.JetStream(t, url).KeyValue(t.Context(), checkpoint.PointerBucket)
	if err != nil {
		t.Fatalf("pointer bucket: %v", err)
	}
	entry, err := pointers.Get(t.Context(), partitionP0)
	if err != nil {
		t.Fatalf("pointer: %v", err)
	}
	var value map[string]any
	if err := json.Unmarshal(entry.Value(), &value); err != nil {
		t.Fatalf("decode the pointer: %v", err)
	}
	value[pointerEpochField] = laterEpoch
	taken, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode the pointer: %v", err)
	}
	if _, err := pointers.Put(t.Context(), partitionP0, taken); err != nil {
		t.Fatalf("take the pointer: %v", err)
	}
}

func TestAPointerTakenByALaterEpochStopsTheStoreAsALostLease(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	store := run.unit.store
	waittest.EventuallyWithin(t, "a committed checkpoint", checkpointDeadline, func() bool {
		return store.Stats().Committed > 0
	})
	takePointer(t, cluster.URLs()[0])
	appendSpan(t, secondTrace, cluster.URLs()...)

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	logtest.AssertErrors(t, run.logs, rolestack.EventLeaseLost)
	difftest.Assert(t, "lost", map[string]any{
		"partition": "p0",
		"stage":     servingStage,
	}, lo.PickByKeys(run.logs.Event(t, rolestack.EventLeaseLost), []string{"partition", "stage"}))
	difftest.Assert(t, "exit", map[string]any{
		"component": checkpointComponent,
		"followup":  true,
	}, lo.PickByKeys(run.logs.Event(t, rolestack.EventComponentExit), []string{"component", "followup"}))
}

func renewedWithin(t *testing.T, url string, within time.Duration) bool {
	t.Helper()
	watcher, err := leaseBucket(t, url).Watch(t.Context(), leaseKeyP0, jetstream.UpdatesOnly())
	if err != nil {
		t.Fatalf("watch the lease key: %v", err)
	}
	defer func() {
		if err := watcher.Stop(); err != nil {
			t.Errorf("stop the lease watch: %v", err)
		}
	}()
	deadline := time.NewTimer(within)
	defer deadline.Stop()
	for {
		select {
		case entry := <-watcher.Updates():
			if entry != nil {
				return entry.Operation() == jetstream.KeyValuePut
			}
		case <-deadline.C:
			return false
		}
	}
}

func TestTheLeaseOutlivesAHeldFinalCheckpoint(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	run := startPartition(t, finalOnlyConfig(t), []string{proxy.URL()})
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	held, fired := holdFirstSubject(proxy, checkpoint.PointerBucket)
	t.Cleanup(held.Release)

	run.sig.Send()
	<-fired

	if !renewedWithin(t, cluster.URLs()[0], takeoverDeadline) {
		t.Errorf("the lease was not renewed while the final checkpoint of the stopping partition was held (R1)")
	}
	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the lease key went away while the final checkpoint of the stopping partition was still held (R1)")
	}
	held.Release()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
}

func TestARestoreThatOutlivesItsBudgetFailsWithTheBudgetCause(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	fired := dropEverySubject(proxy, checkpoint.PointerBucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, restoringWithin(shortRestoreBudget))
	<-fired

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	failed := logtest.ErrorLines(t, run.logs)
	if len(failed) != 1 || !strings.Contains(fmt.Sprint(failed[0]), errRestoreTimeout.Error()) {
		t.Errorf("error lines %v, want one naming the restore budget", failed)
	}
}

func TestAStaleRecoveryTargetKeepsTheCauseAndADiscardableHint(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, finalOnlyConfig(t), cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.stopCleanly(t)

	changed := integrationConfig(t)
	changed.Options.Limits.MaxNodes = changedMaxNodes
	changed.Options.Recovery = &processing.DiscardTarget{
		Checkpoint: testCheckpointName,
	}
	refused := startPartition(t, changed, cluster.URLs())
	rolestacktest.AssertCode(t, <-refused.done, rolestack.ExitFailure, refused.logs)

	failed := refused.logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	cause, _ := failed["cause"].(string)
	current := strings.HasPrefix(hint, discardHintPrefix) && !strings.HasSuffix(hint, testCheckpointName)
	if failed["discardable"] != true || !current {
		t.Errorf("restore_failed %v, want discardable with a hint naming the current checkpoint", failed)
	}
	if !strings.Contains(cause, processing.ErrCheckpointUnusable.Error()) {
		t.Errorf("cause %q lost why the checkpoint cannot start the partition", cause)
	}
	logtest.AssertErrors(t, refused.logs, eventRestoreFailed)
}

func TestAnUnreachableLeaseBucketWarnsWithItsLastError(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, lease.Bucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, remindingEveryAttempt)
	waittest.EventuallyWithin(t, "still_waiting", takeoverDeadline, run.reminded(t, rolestack.StateWaitingLease, firstReminder))
	run.stopCleanly(t)

	line := run.logs.Event(t, rolestack.EventStillWaiting)
	if _, named := line["last_error"]; line["level"] != logtest.LevelWarn || !named {
		t.Errorf("still_waiting %v, want WARN with last_error", line)
	}
}

func TestAPointerThatCannotBeReadIsNotDiscardable(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, "GET.KV_"+checkpoint.PointerBucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, restoringWithin(shortRestoreBudget))

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)

	failed := run.logs.Event(t, eventRestoreFailed)
	if _, hinted := failed["hint"]; failed["stage"] != resumeStage || failed["discardable"] != false || hinted {
		t.Errorf("restore_failed %v, want p0/resume, not discardable and no hint", failed)
	}
	logtest.AssertErrors(t, run.logs, eventRestoreFailed)
}

type recordedSever struct {
	*natsunit.Conns
	events *logtest.EventLog
}

func (r recordedSever) Sever(ctx context.Context) error {
	r.events.Add("sever")
	return r.Conns.Sever(ctx)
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
	cluster := rightstest.StartNATS(t, singleNode)
	config := finalOnlyConfig(t)
	provisionPartition(t, config, cluster.URLs()...)
	run := newRun()
	events := &logtest.EventLog{}
	conn, conns := connLayer(t, run, cluster.URLs()...)
	run.unit = run.newUnit(config, recordedSever{
		Conns:  conns,
		events: events,
	})
	partition := run.unit.layer()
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
	run.launch(t, conn, partition)
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)

	run.sig.Send()

	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitFailure, run.logs)
	<-abandoned.done
	if !errors.Is(abandoned.err, ctxtime.ErrStepAbandoned) {
		t.Errorf("the abandoned stop = %v, want its store step abandoned", abandoned.err)
	}
	difftest.Assert(t, "order", []string{"p0 stop", "conn stop", "conn stopped", "sever", "p0 stopped"}, events.List())
	failed := logtest.Values(run.logs.All(t, rolestack.EventLayerStopFailed), "layer")
	difftest.Assert(t, "layer_stop_failed", []any{"p0"}, failed)
	logtest.AssertErrors(t, run.logs, rolestack.EventStopFailed)
	if !leaseKeyExists(t, cluster.URLs()[0]) {
		t.Errorf("the lease key went away, want it severed rather than released")
	}
}
