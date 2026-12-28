package processing_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const (
	partition       = uint16(3)
	receiveStep     = time.Second
	everyThird      = 3 * receiveStep
	neverFire       = 1000 * time.Hour
	publishEach     = 1
	callsPerBatch   = 2
	tenBatches      = 10
	stepBetweenEnds = 1500 * time.Millisecond
)

var (
	errSpoolFull    = errors.New("spool disk full")
	errUploadLost   = errors.New("upload lost")
	errStoreOffline = errors.New("checkpoint store offline")
	errAbortStuck   = errors.New("spool cannot be removed")
)

type lastPublisher struct {
	last   *topology.Snapshot
	count  int
	fail   error
	cancel context.CancelFunc
}

func (p *lastPublisher) Publish(ctx context.Context, snapshot *topology.Snapshot) error {
	if p.cancel != nil {
		p.cancel()
		return fmt.Errorf("publish: %w", ctx.Err())
	}
	if p.fail != nil {
		return p.fail
	}
	p.last, p.count = snapshot, p.count+1
	return nil
}

func steadyJournal(t *testing.T, size int) []batch.Batch {
	t.Helper()
	batches := make([]batch.Batch, 0, size+1)
	end := telemetrytest.Epoch()
	for index := range size {
		end = end.Add(stepBetweenEnds)
		batches = append(batches, processingtest.TimedPairs(t, uint64(index*callsPerBatch), callsPerBatch, end))
	}
	return append(batches, batch.Heartbeat(batch.AtOnce(end.Add(heartbeatAhead))))
}

type processor struct {
	reader    *processingtest.LogReader
	publisher *lastPublisher
	pipeline  *processing.Pipeline
	clock     *clocktest.Stepping
}

type processorArgs struct {
	log        *processingtest.RetainedLog
	from       uint64
	builder    *topology.Builder
	store      *processingtest.CheckpointStore
	interval   time.Duration
	perReceive int
}

func newProcessor(t *testing.T, args *processorArgs) *processor {
	t.Helper()
	reader, err := args.log.Open(processing.Position{Partition: partition, Sequence: args.from})
	if err != nil {
		t.Fatalf("open the log at %d: %v", args.from, err)
	}
	clock := &clocktest.Stepping{
		At:   telemetrytest.Epoch(),
		Step: receiveStep,
	}
	reader.Clock, reader.PerReceive = clock, args.perReceive
	built := &processor{
		reader:    reader,
		publisher: &lastPublisher{},
		clock:     clock,
	}
	built.pipeline, err = processing.NewPipeline(reader, args.builder, built.publisher, args.store, clock,
		processing.Cadence{
			FirePeriod:         neverFire,
			MaxHeldBytes:       publishEach,
			CheckpointInterval: args.interval,
		})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return built
}

func stepping(t *testing.T, size int, interval time.Duration) (*processor, *processingtest.CheckpointStore,
	*processingtest.RetainedLog,
) {
	t.Helper()
	log := processingtest.NewRetainedLog(partition, steadyJournal(t, size)[:size])
	store := processingtest.NewCheckpointStore(t, log)
	return newProcessor(t, &processorArgs{
		log:        log,
		from:       1,
		builder:    processingtest.NewBuilder(t),
		store:      store,
		interval:   interval,
		perReceive: 1,
	}), store, log
}

func (p *processor) run(t *testing.T) {
	t.Helper()
	if err := p.pipeline.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func assertCommitted(t *testing.T, store *processingtest.CheckpointStore, want []uint64) {
	t.Helper()
	if diff := gocmp.Diff(want, committedThrough(store)); diff != "" {
		t.Errorf("committed through (-want +got):\n%s", diff)
	}
}

func committedThrough(store *processingtest.CheckpointStore) []uint64 {
	committed := store.Committed()
	through := make([]uint64, len(committed))
	for i := range committed {
		through[i] = committed[i].Position.Sequence
	}
	return through
}

func totalCalls(p *processor) uint64 {
	if p.publisher.last == nil {
		return 0
	}
	return p.publisher.last.CallsTotal()
}

func TestACheckpointCoversExactlyWhatWasPublished(t *testing.T) {
	log := processingtest.NewRetainedLog(partition, steadyJournal(t, tenBatches))
	store := processingtest.NewCheckpointStore(t, log)
	p := newProcessor(t, &processorArgs{
		log:        log,
		from:       1,
		builder:    processingtest.NewBuilder(t),
		store:      store,
		interval:   2 * receiveStep,
		perReceive: 2,
	})
	var problems []string
	store.OnBegin(func(meta *processing.CheckpointMeta) {
		problems = append(problems, coverageProblems(p, log, meta)...)
	})

	p.run(t)

	if len(problems) > 0 {
		t.Errorf("checkpoints that do not cover what was published:\n%v", problems)
	}
	assertCommitted(t, store, []uint64{4, 8, tenBatches + 1})
}

func coverageProblems(p *processor, log *processingtest.RetainedLog, meta *processing.CheckpointMeta) []string {
	handedOut := p.reader.HandedOut()
	var problems []string
	if want := uint64(len(handedOut)); meta.Position != (processing.Position{
		Partition: partition,
		Sequence:  want,
	}) {
		problems = append(problems, fmt.Sprintf("position %+v, but %d batches were applied", meta.Position, want))
	}
	if last := handedOut[len(handedOut)-1].Batch().ReceivedAt; !meta.ReceivedAt.Equal(last) {
		problems = append(problems, fmt.Sprintf("received at %s, the last applied batch at %s", meta.ReceivedAt, last))
	}
	for _, delivery := range handedOut {
		if delivery.Released() != 1 {
			problems = append(problems, fmt.Sprintf("batch %d released %d times before its checkpoint",
				delivery.Position().Sequence, delivery.Released()))
		}
	}
	if first := log.FirstRetained(); first != 1 && first > meta.Position.Sequence {
		problems = append(problems, fmt.Sprintf("retention at %d before the checkpoint through %d was committed",
			first, meta.Position.Sequence))
	}
	return problems
}

const lastPeriodic = 9

func TestCheckpointsFollowTheInterval(t *testing.T) {
	p, store, log := stepping(t, tenBatches, everyThird)

	p.run(t)

	assertCommitted(t, store, []uint64{3, 6, 9, tenBatches})
	if got := log.FirstRetained(); got != lastPeriodic+1 {
		t.Errorf("first retained = %d, want %d: the final checkpoint of the drain leaves retention alone", got,
			lastPeriodic+1)
	}
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want no failure", got)
	}
}

func TestCheckpointIsSkippedWhileThePreviousUploads(t *testing.T) {
	p, store, _ := stepping(t, tenBatches, everyThird)
	attempts := 0
	store.OnBegin(func(*processing.CheckpointMeta) {
		attempts++
		store.SetBusy(attempts == 1)
	})

	p.run(t)

	assertCommitted(t, store, []uint64{6, 9, tenBatches})
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want no failure: a busy store only skips", got)
	}
	if got := totalCalls(p); got != tenBatches*callsPerBatch {
		t.Errorf("published %d calls, want %d: a skipped checkpoint must not stop processing", got,
			tenBatches*callsPerBatch)
	}
}

type failOnce struct {
	attempts int
}

func (f *failOnce) first() bool {
	return f.attempts == 1
}

func TestAFailedCheckpointIsCountedAndProcessingContinues(t *testing.T) {
	type want struct {
		aborted int
		failed  [processing.CheckpointSteps]uint64
	}
	tests := []struct {
		name string
		args func(store *processingtest.CheckpointStore, once *failOnce)
		want want
	}{
		{
			name: "begin fails",
			args: func(store *processingtest.CheckpointStore, once *failOnce) {
				store.OnBegin(func(*processing.CheckpointMeta) {
					once.attempts++
					store.FailBegin(failIf(once, errStoreOffline))
				})
			},
			want: want{
				failed: [processing.CheckpointSteps]uint64{
					processing.CheckpointBegin: 1,
				},
			},
		},
		{
			name: "write fails",
			args: func(store *processingtest.CheckpointStore, once *failOnce) {
				store.OnBegin(func(*processing.CheckpointMeta) {
					once.attempts++
				})
				store.OnWrite(func() error {
					return failIf(once, errSpoolFull)
				})
			},
			want: want{
				aborted: 1,
				failed: [processing.CheckpointSteps]uint64{
					processing.CheckpointWrite: 1,
				},
			},
		},
		{
			name: "close fails",
			args: func(store *processingtest.CheckpointStore, once *failOnce) {
				store.OnBegin(func(*processing.CheckpointMeta) {
					once.attempts++
					store.FailClose(failIf(once, errUploadLost))
				})
			},
			want: want{
				failed: [processing.CheckpointSteps]uint64{
					processing.CheckpointClose: 1,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, store, log := stepping(t, tenBatches, everyThird)
			once := &failOnce{}
			tt.args(store, once)

			p.run(t)

			assertFailedOnce(t, p, store, []uint64{6, 9, tenBatches}, tt.want.aborted, tt.want.failed)
			if got := log.FirstRetained(); got != lastPeriodic+1 {
				t.Errorf("first retained = %d, want %d", got, lastPeriodic+1)
			}
		})
	}
}

func failIf(once *failOnce, err error) error {
	if once.first() {
		return err
	}
	return nil
}

func assertFailedOnce(t *testing.T, p *processor, store *processingtest.CheckpointStore, committed []uint64,
	aborted int, failed [processing.CheckpointSteps]uint64,
) {
	t.Helper()
	assertCommitted(t, store, committed)
	if got := p.pipeline.CheckpointStats().Failed; got != failed {
		t.Errorf("failures by step = %v, want %v", got, failed)
	}
	if got := store.Aborted(); got != aborted {
		t.Errorf("aborted %d spools, want %d", got, aborted)
	}
	if got := store.Unfinished(); got != 0 {
		t.Errorf("%d checkpoint writers left neither closed nor aborted", got)
	}
	if got := totalCalls(p); got != tenBatches*callsPerBatch {
		t.Errorf("published %d calls, want %d: a failed checkpoint must not stop processing", got,
			tenBatches*callsPerBatch)
	}
}

func TestProcessorStopWritesAFinalCheckpoint(t *testing.T) {
	p, store, log := stepping(t, 5, time.Hour)

	p.run(t)

	assertCommitted(t, store, []uint64{5})
	if got := log.FirstRetained(); got != 1 {
		t.Errorf("first retained = %d, want 1", got)
	}
}

func TestACheckpointIsNotRepeatedWithoutNewBatches(t *testing.T) {
	p, store, _ := stepping(t, 3, receiveStep)

	p.run(t)

	assertCommitted(t, store, []uint64{1, 2, 3})
}

func TestAStopWithNothingNewWritesNoCheckpoint(t *testing.T) {
	p, store, _ := stepping(t, 0, everyThird)

	p.run(t)

	if got := store.Committed(); len(got) != 0 {
		t.Errorf("committed %+v with nothing applied", got)
	}
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want none", got)
	}
}

func TestAPublishFailureWritesNoCheckpoint(t *testing.T) {
	p, store, log := stepping(t, tenBatches, receiveStep)
	p.publisher.fail = errPublishBroken

	err := p.pipeline.Run(t.Context())

	if !errors.Is(err, errPublishBroken) {
		t.Fatalf("Run = %v, want the publish error", err)
	}
	if got := store.Committed(); len(got) != 0 {
		t.Errorf("committed %+v after a failed publish", got)
	}
	if got := log.FirstRetained(); got != 1 {
		t.Errorf("first retained = %d, want 1: nothing may be dropped", got)
	}
}

func TestACheckpointWithoutAnIntervalIsNeverWritten(t *testing.T) {
	p, store, log := stepping(t, tenBatches, 0)

	p.run(t)

	if got := store.Committed(); len(got) != 0 {
		t.Errorf("committed %+v with checkpoints off", got)
	}
	if got := log.FirstRetained(); got != 1 {
		t.Errorf("first retained = %d, want 1", got)
	}
}

func TestNewPipelineRefusesACheckpointCadenceItCannotKeep(t *testing.T) {
	store := processingtest.NewCheckpointStore(t, nil)
	tests := []struct {
		name  string
		store *processingtest.CheckpointStore
		args  time.Duration
	}{
		{name: "an interval without a store", args: time.Second},
		{name: "a negative interval", store: store, args: -time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sink processingtest.CheckpointSink
			if tt.store != nil {
				sink = tt.store
			}
			cadence := processing.Cadence{
				FirePeriod:         time.Second,
				MaxHeldBytes:       1,
				CheckpointInterval: tt.args,
			}

			_, err := processing.NewPipeline(&scriptedFeed{}, processingtest.NewBuilder(t), &lastPublisher{}, sink,
				clocktest.NewManual(time.Time{}), cadence)

			if !errors.Is(err, processing.ErrInvalidCadence) {
				t.Errorf("NewPipeline = %v, want ErrInvalidCadence", err)
			}
		})
	}
}

func TestACheckpointIsTimed(t *testing.T) {
	p, store, _ := stepping(t, 3, receiveStep)
	store.OnWrite(func() error {
		p.clock.Advance()
		return nil
	})

	p.run(t)
	widest := p.pipeline.TakeTimings()

	if widest.Checkpoint < receiveStep {
		t.Errorf("checkpoint timing = %s, want at least %s", widest.Checkpoint, receiveStep)
	}
}

func TestEveryCheckpointStepHasItsOwnName(t *testing.T) {
	named := map[string]processing.CheckpointStep{}
	for step := range processing.CheckpointSteps {
		if other, taken := named[step.String()]; taken || step.String() == "" {
			t.Errorf("step %d is named %q, like step %d or not at all", step, step.String(), other)
		}
		named[step.String()] = step
	}
}

func TestCheckpointStatsCanBeReadWhileThePipelineRuns(t *testing.T) {
	p, store, _ := stepping(t, tenBatches, receiveStep)
	attempts := 0
	store.OnBegin(func(*processing.CheckpointMeta) {
		attempts++
		if attempts%2 == 1 {
			store.FailBegin(errStoreOffline)
			return
		}
		store.FailBegin(nil)
	})
	done := make(chan struct{})
	var reader sync.WaitGroup
	reader.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				p.pipeline.CheckpointStats()
			}
		}
	})

	p.run(t)
	close(done)
	reader.Wait()

	if got := p.pipeline.CheckpointStats().Failed[processing.CheckpointBegin]; got != 5 {
		t.Errorf("failed to begin %d times, want 5", got)
	}
}

func TestAFailedCheckpointIsRetriedAtTheStop(t *testing.T) {
	p, store, _ := stepping(t, 3, everyThird)
	once := &failOnce{}
	store.OnBegin(func(*processing.CheckpointMeta) {
		once.attempts++
		store.FailBegin(failIf(once, errStoreOffline))
	})

	p.run(t)

	assertCommitted(t, store, []uint64{3})
	if got := p.pipeline.CheckpointStats().Failed[processing.CheckpointBegin]; got != 1 {
		t.Errorf("failed to begin %d times, want 1", got)
	}
}

func TestAnAbortThatFailsIsReportedWithTheWriteError(t *testing.T) {
	p, store, _ := stepping(t, 3, everyThird)
	store.OnWrite(func() error { return errSpoolFull })
	store.FailAbort(errAbortStuck)

	err := p.pipeline.Run(t.Context())

	if !errors.Is(err, errSpoolFull) || !errors.Is(err, errAbortStuck) {
		t.Fatalf("Run = %v, want the final checkpoint's write and abort errors", err)
	}
	if got := store.Unfinished(); got != 0 {
		t.Errorf("%d checkpoint writers left open", got)
	}
}

func TestALostFinalCheckpointFailsTheStop(t *testing.T) {
	tests := []struct {
		name    string
		args    func(store *processingtest.CheckpointStore)
		want    string
		wantErr error
	}{
		{
			name: "it cannot begin",
			args: func(store *processingtest.CheckpointStore) {
				store.FailBegin(errStoreOffline)
			},
			want:    "drain: final checkpoint: begin checkpoint through 5: ",
			wantErr: errStoreOffline,
		},
		{
			name: "it cannot be written",
			args: func(store *processingtest.CheckpointStore) {
				store.OnWrite(func() error {
					return errSpoolFull
				})
			},
			want:    "drain: final checkpoint: write checkpoint through 5: ",
			wantErr: errSpoolFull,
		},
		{
			name: "it cannot be closed",
			args: func(store *processingtest.CheckpointStore) {
				store.FailClose(errUploadLost)
			},
			want:    "drain: final checkpoint: close checkpoint through 5: ",
			wantErr: errUploadLost,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, store, log := stepping(t, 5, everyThird)
			attempts := 0
			store.OnBegin(func(*processing.CheckpointMeta) {
				attempts++
				if attempts == 2 {
					tt.args(store)
				}
			})

			err := p.pipeline.Run(t.Context())

			if !errors.Is(err, tt.wantErr) || !strings.HasPrefix(err.Error(), tt.want) {
				t.Fatalf("Run = %v, want %q and the cause", err, tt.want)
			}
			assertCommitted(t, store, []uint64{3})
			if got := log.FirstRetained(); got != 4 {
				t.Errorf("first retained = %d, want 4: what the lost checkpoint covered stays in the journal", got)
			}
		})
	}
}

func TestABusyStoreAtTheStopOnlySkipsTheFinalCheckpoint(t *testing.T) {
	p, store, log := stepping(t, 2, everyThird)
	store.SetBusy(true)
	attempts := 0
	store.OnBegin(func(*processing.CheckpointMeta) {
		attempts++
	})

	p.run(t)

	if attempts != 1 {
		t.Errorf("tried %d checkpoints, want 1: the final one", attempts)
	}
	if got := store.Committed(); len(got) != 0 {
		t.Errorf("committed %+v, want nothing: the store was busy", got)
	}
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want no failure", got)
	}
	if got := log.FirstRetained(); got != 1 {
		t.Errorf("first retained = %d, want 1", got)
	}
}

func TestACheckpointCutByTheCallerStopsWithoutAFailure(t *testing.T) {
	p, store, _ := stepping(t, tenBatches, everyThird)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store.OnWrite(func() error {
		cancel()
		return context.Canceled
	})

	err := p.pipeline.Run(ctx)

	if err != nil {
		t.Fatalf("Run = %v, want a quiet stop", err)
	}
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want nothing counted", got)
	}
	if got := len(p.reader.HandedOut()); got != 3 {
		t.Errorf("handed out %d batches, want 3: Run must stop at the cut checkpoint", got)
	}
	if got := store.Unfinished(); got != 0 {
		t.Errorf("%d checkpoint writers left open", got)
	}
}

func TestAnUploadLostAfterCloseLeavesThePreviousCheckpoint(t *testing.T) {
	p, store, log := stepping(t, tenBatches, everyThird)
	attempts := 0
	store.OnBegin(func(*processing.CheckpointMeta) {
		attempts++
		store.LoseUploads(attempts > 1)
	})

	p.run(t)

	assertCommitted(t, store, []uint64{3})
	if attempts != 4 {
		t.Errorf("wrote %d checkpoints, want 4", attempts)
	}
	if got := log.FirstRetained(); got != 4 {
		t.Errorf("first retained = %d, want 4", got)
	}
}

type straySink struct {
	writer  *abortCounter
	err     error
	nothing bool
	secured uint64
}

func (s *straySink) CommittedThrough() uint64 {
	return s.secured
}

type abortCounter struct {
	aborted int
}

func (*abortCounter) Write(data []byte) (int, error) {
	return len(data), nil
}

func (*abortCounter) Close() error {
	return nil
}

func (a *abortCounter) Abort() error {
	a.aborted++
	return nil
}

func (s *straySink) Begin(ctx context.Context, _ *processing.CheckpointMeta) (processing.CheckpointWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.nothing {
		return nil, nil
	}
	return s.writer, s.err
}

func (s *straySink) BeginOnStop(ctx context.Context, meta *processing.CheckpointMeta) (processing.CheckpointWriter,
	error,
) {
	return s.Begin(ctx, meta)
}

func TestAStoreThatBreaksTheBeginContractLeavesNoSpoolAndFails(t *testing.T) {
	tests := []struct {
		name        string
		args        *straySink
		wantAborted int
		wantErr     error
	}{
		{name: "a writer with an error", args: &straySink{
			writer: &abortCounter{},
			err:    errStoreOffline,
		},
			wantAborted: 1, wantErr: errStoreOffline},
		{name: "no writer and no error", args: &straySink{
			writer:  &abortCounter{},
			nothing: true,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := processingtest.NewRetainedLog(partition, steadyJournal(t, 3)[:3])
			reader, err := log.Open(processing.Position{
				Partition: partition,
				Sequence:  1,
			})
			if err != nil {
				t.Fatal(err)
			}
			pipeline, err := processing.NewPipeline(reader, processingtest.NewBuilder(t), &lastPublisher{}, tt.args,
				&clocktest.Stepping{
					At:   telemetrytest.Epoch(),
					Step: receiveStep,
				},
				processing.Cadence{
					FirePeriod:         neverFire,
					MaxHeldBytes:       publishEach,
					CheckpointInterval: time.Hour,
				})
			if err != nil {
				t.Fatalf("NewPipeline: %v", err)
			}

			err = pipeline.Run(t.Context())

			if err == nil || (tt.wantErr != nil && !errors.Is(err, tt.wantErr)) {
				t.Errorf("Run = %v, want the lost final checkpoint (%v)", err, tt.wantErr)
			}
			if got := tt.args.writer.aborted; got != tt.wantAborted {
				t.Errorf("aborted %d writers, want %d", got, tt.wantAborted)
			}
			if got := pipeline.CheckpointStats().Failed[processing.CheckpointBegin]; got != 1 {
				t.Errorf("failed = %d, want 1", got)
			}
		})
	}
}

func TestACancelDuringTheDrainIsAQuietStop(t *testing.T) {
	p, store, _ := stepping(t, 0, everyThird)
	ctx, cancel := context.WithCancel(t.Context())
	p.publisher.cancel = cancel

	err := p.pipeline.Run(ctx)

	if err != nil {
		t.Errorf("Run = %v, want nil", err)
	}
	if got := store.Committed(); len(got) != 0 {
		t.Errorf("committed %+v", got)
	}
}

func TestAClockThatJumpsBackCostsOneEarlyCheckpoint(t *testing.T) {
	p, store, _ := stepping(t, tenBatches, everyThird)
	jumped := false
	store.OnBegin(func(*processing.CheckpointMeta) {
		if !jumped {
			jumped = true
			p.clock.At = p.clock.At.Add(-time.Hour)
		}
	})

	p.run(t)

	assertCommitted(t, store, []uint64{3, 4, 7, tenBatches})
}

func TestASpoolLeftByACutCheckpointIsReported(t *testing.T) {
	p, store, _ := stepping(t, tenBatches, everyThird)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store.OnWrite(func() error {
		cancel()
		return context.Canceled
	})
	store.FailAbort(errAbortStuck)

	err := p.pipeline.Run(ctx)

	if err != nil {
		t.Fatalf("Run = %v, want a quiet stop", err)
	}
	if stats := p.pipeline.CheckpointStats(); stats.Failed[processing.CheckpointWrite] != 1 {
		t.Errorf("stats = %+v, want one failure of the write that left its spool", stats)
	}
}

func TestTheFinalCheckpointOfTheDrainGetsPastOneStillInFlight(t *testing.T) {
	p, store, log := stepping(t, tenBatches, everyThird)
	release := store.Hold()

	p.run(t)
	release()

	assertCommitted(t, store, []uint64{3, tenBatches})
	if got := p.pipeline.CheckpointStats().Failed; got != ([processing.CheckpointSteps]uint64{}) {
		t.Errorf("failed = %v, want no failure", got)
	}
	if got := log.FirstRetained(); got != 3+1 {
		t.Errorf("first retained = %d, want 4: only the periodic checkpoint moves retention", got)
	}
}
