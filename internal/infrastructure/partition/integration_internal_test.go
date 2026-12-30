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
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease/leasetest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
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
	recoveryPrefix      = testRecoveryEnv + "="
	nodesBackHintPrefix = "put NODES_VARIABLE back to at least 100, the saved graph is kept; " +
		"only to start with an empty graph set " + recoveryPrefix + "discard:p0:"
	acquireStage      = "p0/acquire"
	stepPrefix        = "p0/"
	leaseLostCause    = "partition lease lost"
	pointerEpochField = "epoch"
)

func TestAPartitionServesAndReleasesItsLeaseOnSigterm(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.Life.Served)
	if _, err := run.graph.Latest(t.Context()); err != nil {
		t.Errorf("graph after serving: %v, want the restored snapshot", err)
	}
	if !run.Stack.Layers[partitionLayer].Ready() {
		t.Errorf("partition not ready while serving")
	}

	run.StopCleanly(t)

	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, run.Logs))
	stops := []string{"layer_stopped tails", "layer_stopped p0", "layer_stopped conn"}
	difftest.Assert(t, "stops", stops, rolestacktest.StopLines(t, run.Logs))
	difftest.Assert(t, "feed_resumed", map[string]any{
		"partition": "p0",
		"found":     false,
		"after":     float64(0),
		"epoch":     float64(1),
		"attempts":  float64(1),
	}, lo.PickByKeys(run.Logs.Event(t, eventFeedResumed), []string{"partition", "found", "after", "epoch", "attempts"}))
	difftest.Assert(t, "feed_unprocessed", map[string]any{
		"partition": "p0",
		"batches":   float64(0),
	}, lo.PickByKeys(run.Logs.Event(t, eventFeedUnprocessed), []string{"partition", "batches"}))
	difftest.Assert(t, "checkpoint.stopped", map[string]any{
		"partition":         "p0",
		"committed_through": float64(0),
		"finals":            float64(0),
		"left_at_stop":      float64(0),
	}, lo.PickByKeys(run.Logs.Event(t, eventCheckpointStopped),
		[]string{"partition", "committed_through", "finals", "left_at_stop"}))
	logtest.AssertErrors(t, run.Logs)
	if leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])) {
		t.Errorf("lease key %s still held after a clean stop", leasetest.FirstPartitionKey)
	}
}

func TestTheNextStartResumesFromTheFinalCheckpointAndDoesNotRereadWhatItCovers(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := finalOnlyConfig(t)
	first := startPartition(t, config, cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.StopCleanly(t)
	through, _ := first.Logs.Event(t, eventCheckpointStopped)["committed_through"].(float64)
	if through == 0 {
		t.Fatalf("checkpoint.stopped %v, want a committed position", first.Logs.Event(t, eventCheckpointStopped))
	}

	second := startPartition(t, config, cluster.URLs())
	servedWithRecords(t, second, secondTrace, cluster.URLs()...)
	read := second.unit.feed.Stats().Read
	second.StopCleanly(t)

	difftest.Assert(t, "records read after the resume", uint64(readAfterResume), read)
	resumed := second.Logs.Event(t, eventFeedResumed)
	if resumed["found"] != true || resumed["after"] == float64(0) {
		t.Errorf("second feed_resumed %v, want the final checkpoint found", resumed)
	}
	since := first.unit.resumed.Builder.Continuity().Since
	if since.IsZero() {
		t.Fatal("the first life left no bound")
	}
	if got := second.unit.resumed.Builder.Continuity().Since; !got.Equal(since) {
		t.Errorf("the second life reads without a gap since %s, want the bound of the first life %s", got, since)
	}
	difftest.Assert(t, "the position the second life starts from", uint64(through), second.unit.feed.Standing().Position)
	difftest.Assert(t, "work of the second life after its final checkpoint", processing.CheckpointStats{
		AppliedThrough: uint64(through) + second.unit.feed.Stats().Read,
	}, second.unit.pipeline.CheckpointStats())
}

func TestASecondPartitionRemindsWithTheHolderWhileWaitingAndTakesOverOnRelease(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "first serving", first.Life.Served)
	second := startPartition(t, integrationConfig(t), cluster.URLs(), remindingEveryAttempt)
	waittest.EventuallyWithin(
		t,
		"reminders while the first holds the lease",
		takeoverDeadline,
		second.reminded(t, rolestack.StateWaitingLease, remindersWhileHeld),
	)
	if second.Life.Served() {
		t.Fatalf("second processor serves while the first holds the lease")
	}
	reminders := lo.Map(second.Logs.All(t, rolestack.EventStillWaiting), func(line map[string]any, _ int) map[string]any {
		return map[string]any{
			"level":     line["level"],
			"partition": line["partition"],
			"holder":    holderInstance(line),
		}
	})

	first.StopCleanly(t)
	waittest.EventuallyWithin(t, "second serving after the release", takeoverDeadline, second.Life.Served)
	second.StopCleanly(t)

	held := map[string]any{
		"level":     logtest.LevelInfo,
		"partition": "p0",
		"holder":    rightstest.Instance(rights.ProcessorName),
	}
	difftest.Assert(t, "reminders", []map[string]any{held, held}, reminders[:remindersWhileHeld])
	want := []string{"starting", "connecting", "waiting_lease", "restoring", "serving", "draining", "stopped"}
	difftest.Assert(t, "second timeline", want, rolestacktest.Timeline(t, second.Logs))
	logtest.AssertErrors(t, second.Logs)
}

func TestASignalWhileWaitingForTheLeaseIsCodeZero(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "first serving", first.Life.Served)
	second := startPartition(t, integrationConfig(t), cluster.URLs(), remindingEveryAttempt)
	waittest.EventuallyWithin(
		t,
		"second waiting",
		takeoverDeadline,
		second.reminded(t, rolestack.StateWaitingLease, firstReminder),
	)

	second.StopCleanly(t)

	difftest.Assert(t, "stage", acquireStage, second.Logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, second.Logs, rolestack.EventLayerStopFailed)
	if !leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])) {
		t.Errorf("the waiting processor's stop released the first processor's lease")
	}
	first.StopCleanly(t)
}

func discardTargetOf(t *testing.T, refused *partitionRun) *processing.DiscardTarget {
	t.Helper()
	hint, _ := refused.Logs.Event(t, eventRestoreFailed)["hint"].(string)
	_, discard, _ := strings.Cut(hint, recoveryPrefix)
	target, err := parseRecovery(discard, 0)
	if err != nil {
		t.Fatalf("parse the hint %q: %v", hint, err)
	}
	return target
}

func TestAnIncompatibleCheckpointFailsClosedAndItsHintDiscardsIt(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.StopCleanly(t)

	changed := integrationConfig(t)
	changed.Options.Limits.MaxNodes = changedMaxNodes
	refused := startPartition(t, changed, cluster.URLs())
	rolestacktest.AssertCode(t, <-refused.Done, rolestack.ExitFailure, refused.Logs)
	failed := refused.Logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	if failed["stage"] != resumeStage || failed["discardable"] != true || !strings.HasPrefix(hint, nodesBackHintPrefix) {
		t.Fatalf("restore_failed %v, want a discardable failure with its hint", failed)
	}
	logtest.AssertErrors(t, refused.Logs, eventRestoreFailed)
	difftest.Assert(t, "timeline", []string{"starting", "connecting", "waiting_lease", "restoring", "aborting", "stopped"},
		rolestacktest.Timeline(t, refused.Logs))

	changed.Options.Recovery = discardTargetOf(t, refused)
	discarded := startPartition(t, changed, cluster.URLs())
	waittest.Eventually(t, "serving after the discard", discarded.Life.Served)
	discarded.StopCleanly(t)
	discarded.Logs.Event(t, eventCheckpointDiscarded)
	logtest.AssertNoLine(t, discarded.Logs, eventRecoveryUnused)
	logtest.AssertErrors(t, discarded.Logs)
}

func TestARecoveryTargetLeftAfterItsDiscardOnlyWarns(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	target := processing.DiscardTarget{
		FirstSeq: 1,
	}
	config.Options.Recovery = &target
	run := startPartition(t, config, cluster.URLs())
	waittest.Eventually(t, "serving", run.Life.Served)
	run.StopCleanly(t)
	difftest.Assert(t, "target", formatRecovery(target), run.Logs.Event(t, eventRecoveryUnused)["target"])
	logtest.AssertErrors(t, run.Logs)
}

func TestAPipelineExitWhileServingIsCodeOneAndAborting(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.Life.Served)

	run.unit.feed.Close()

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)
	if !slices.Contains(rolestacktest.Timeline(t, run.Logs), string(rolestack.StateAborting)) {
		t.Errorf("timeline %v has no %s", rolestacktest.Timeline(t, run.Logs), rolestack.StateAborting)
	}
	exits := logtest.Picked(run.Logs.All(t, rolestack.EventComponentExit), "level", "component")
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
	waittest.Eventually(t, "serving", run.Life.Served)
	leasetest.PlantFirstKey(t, natsjstest.JetStream(t, cluster.URLs()[0]), leasetest.Intruder)
	waittest.EventuallyWithin(t, "ready drops", leaseLossDeadline, func() bool {
		return !run.Stack.Layers[partitionLayer].Ready()
	})

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)
	logtest.AssertErrors(t, run.Logs, rolestack.EventLeaseLost)
	lost := run.Logs.Event(t, rolestack.EventLeaseLost)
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
		logtest.LineWith(t, run.Logs, rolestack.EventState, "state", string(rolestack.StateRestoring)),
	)

	run.StopCleanly(t)

	stage, _ := run.Logs.Event(t, rolestack.EventStartCanceled)["stage"].(string)
	if !strings.HasPrefix(stage, stepPrefix) {
		t.Errorf("start_canceled stage %q, want a restore step of p0", stage)
	}
	logtest.AssertNoLine(t, run.Logs, rolestack.EventLayerStopFailed)
	if leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])) {
		t.Errorf("lease key %s still held after a signal while restoring", leasetest.FirstPartitionKey)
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

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)
	logtest.AssertErrors(t, run.Logs, rolestack.EventLeaseLost)
	difftest.Assert(t, "lost", map[string]any{
		"partition": "p0",
		"stage":     servingStage,
	}, lo.PickByKeys(run.Logs.Event(t, rolestack.EventLeaseLost), []string{"partition", "stage"}))
	difftest.Assert(t, "exit", map[string]any{
		"component": stepPrefix + componentCheckpoint,
		"followup":  true,
	}, lo.PickByKeys(run.Logs.Event(t, rolestack.EventComponentExit), []string{"component", "followup"}))
}

func renewedWithin(t *testing.T, url string, within time.Duration) bool {
	t.Helper()
	watcher := leasetest.WatchFirstKey(t, natsjstest.JetStream(t, url))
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

	run.Notify.Send()
	<-fired

	if !renewedWithin(t, cluster.URLs()[0], takeoverDeadline) {
		t.Errorf("the lease was not renewed while the final checkpoint of the stopping partition was held (R1)")
	}
	if !leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])) {
		t.Errorf("the lease key went away while the final checkpoint of the stopping partition was still held (R1)")
	}
	held.Release()
	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitOK, run.Logs)
}

func TestARestoreThatOutlivesItsBudgetFailsWithTheBudgetCause(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	fired := dropEverySubject(proxy, checkpoint.PointerBucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, restoringWithin(shortRestoreBudget))
	<-fired

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)
	failed := logtest.ErrorLines(t, run.Logs)
	if len(failed) != 1 || !strings.Contains(fmt.Sprint(failed[0]), errRestoreTimeout.Error()) {
		t.Errorf("error lines %v, want one naming the restore budget", failed)
	}
}

func TestAStaleRecoveryTargetKeepsTheCauseAndADiscardableHint(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, finalOnlyConfig(t), cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.StopCleanly(t)

	changed := integrationConfig(t)
	changed.Options.Limits.MaxNodes = changedMaxNodes
	changed.Options.Recovery = &processing.DiscardTarget{
		Checkpoint: testCheckpointName,
	}
	refused := startPartition(t, changed, cluster.URLs())
	rolestacktest.AssertCode(t, <-refused.Done, rolestack.ExitFailure, refused.Logs)

	failed := refused.Logs.Event(t, eventRestoreFailed)
	hint, _ := failed["hint"].(string)
	cause, _ := failed["cause"].(string)
	current := strings.HasPrefix(hint, nodesBackHintPrefix) && !strings.HasSuffix(hint, testCheckpointName)
	if failed["discardable"] != true || !current {
		t.Errorf("restore_failed %v, want discardable with a hint naming the current checkpoint", failed)
	}
	if !strings.Contains(cause, processing.ErrCheckpointUnusable.Error()) {
		t.Errorf("cause %q lost why the checkpoint cannot start the partition", cause)
	}
	logtest.AssertErrors(t, refused.Logs, eventRestoreFailed)
}

func TestAnUnreachableLeaseBucketWarnsWithItsLastError(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, lease.Bucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, remindingEveryAttempt)
	waittest.EventuallyWithin(t, "still_waiting", takeoverDeadline, run.reminded(t, rolestack.StateWaitingLease, firstReminder))
	run.StopCleanly(t)

	line := run.Logs.Event(t, rolestack.EventStillWaiting)
	if _, named := line["last_error"]; line["level"] != logtest.LevelWarn || !named {
		t.Errorf("still_waiting %v, want WARN with last_error", line)
	}
}

func TestAPointerThatCannotBeReadIsNotDiscardable(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	dropEverySubject(proxy, "GET.KV_"+checkpoint.PointerBucket)
	run := startPartitionThrough(t, integrationConfig(t), cluster, proxy, restoringWithin(shortRestoreBudget))

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)

	failed := run.Logs.Event(t, eventRestoreFailed)
	if _, hinted := failed["hint"]; failed["stage"] != resumeStage || failed["discardable"] != false || hinted {
		t.Errorf("restore_failed %v, want p0/resume, not discardable and no hint", failed)
	}
	logtest.AssertErrors(t, run.Logs, eventRestoreFailed)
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

type lingeringSupervisor struct {
	rolestack.Supervisor
	component string
	until     <-chan struct{}
}

func (l lingeringSupervisor) Spawn(component string, run func() error) {
	if component != l.component {
		l.Supervisor.Spawn(component, run)
		return
	}
	l.Supervisor.Spawn(component, func() error {
		err := run()
		<-l.until
		return err
	})
}

type lingeringUnit struct {
	rolestack.Unit
	component string
	until     <-chan struct{}
}

func (l lingeringUnit) Start(ctx context.Context, sup rolestack.Supervisor) error {
	return l.Unit.Start(ctx, lingeringSupervisor{
		Supervisor: sup,
		component:  l.component,
		until:      l.until,
	})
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
	partitionStopped := make(chan struct{})
	abandoned := &recordedStop{
		Unit: lingeringUnit{
			Unit:      partition.Unit,
			component: run.unit.component(componentCheckpoint),
			until:     partitionStopped,
		},
		events: events,
		name:   "p0",
		hold:   closed.done,
		done:   partitionStopped,
	}
	partition.Unit = abandoned
	partition.StopBudget = abandonedStopBudget
	run.launch(t, conn, partition)
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)

	run.Notify.Send()

	rolestacktest.AssertCode(t, <-run.Done, rolestack.ExitFailure, run.Logs)
	<-abandoned.done
	if !errors.Is(abandoned.err, ctxtime.ErrStepAbandoned) {
		t.Errorf("the abandoned stop = %v, want its store step abandoned", abandoned.err)
	}
	difftest.Assert(t, "order", []string{"p0 stop", "conn stop", "conn stopped", "sever", "p0 stopped"}, events.List())
	failed := logtest.Values(run.Logs.All(t, rolestack.EventLayerStopFailed), "layer")
	difftest.Assert(t, "layer_stop_failed", []any{"p0"}, failed)
	logtest.AssertErrors(t, run.Logs, rolestack.EventStopFailed)
	if !leasetest.FirstKeyExists(t, natsjstest.JetStream(t, cluster.URLs()[0])) {
		t.Errorf("the lease key went away, want it severed rather than released")
	}
}
