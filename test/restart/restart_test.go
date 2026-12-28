package restart_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	killSeed       = 20261113
	killScenarios  = 100
	partition      = uint16(1)
	minBatches     = 20
	extraBatches   = 60
	maxPerReceive  = 4
	maxInterval    = 4
	maxCalls       = 4
	maxEndStepMs   = 3000
	services       = 5
	killInWriteOdd = 3
	receiveStep    = time.Second
	neverFire      = 1000 * time.Hour
	publishEach    = 1
	publishOnShape = 1 << 30
	heartbeatAhead = 10 * time.Minute
	earlyFire      = 2 * time.Second
	killSeries     = 64
	killSketch     = 1 << 11
)

var firePeriods = []time.Duration{neverFire, earlyFire}

var heldLimits = []int64{publishEach, publishOnShape}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func killLimits() topology.Limits {
	limits := topologytest.Limits()
	limits.MaxSeries, limits.SketchEntries = killSeries, killSketch
	return limits
}

func restored(t *testing.T, store *processingtest.CheckpointStore) (processing.Resumed, *topologytest.WindowLog) {
	t.Helper()
	log := &topologytest.WindowLog{}
	resumed, err := processing.Resume(t.Context(), store, processing.ResumeRequest{
		Partition: partition,
		Limits:    new(killLimits()),
		StartedAt: telemetrytest.Epoch(),
		Options:   []topology.Option{topology.WithWindowSink(log), topology.WithIncompleteSink(log)},
	})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	return resumed, log
}

type lastPublisher struct {
	last *topology.Snapshot
}

func (p *lastPublisher) Publish(_ context.Context, snapshot *topology.Snapshot) error {
	p.last = snapshot
	return nil
}

func randomJournal(t *testing.T, rng *rand.Rand) []batch.Batch {
	t.Helper()
	size := minBatches + rng.IntN(extraBatches)
	batches := make([]batch.Batch, 0, size+1)
	end, trace := telemetrytest.Epoch(), uint64(0)
	for range size {
		end = end.Add(time.Duration(rng.IntN(maxEndStepMs)) * time.Millisecond)
		calls := 1 + rng.IntN(maxCalls)
		caller, callee := fmt.Sprintf("svc-%d", rng.IntN(services)), fmt.Sprintf("svc-%d", rng.IntN(services))
		batches = append(batches, processingtest.TimedCalls(t, trace, calls, caller, callee, end))
		trace += uint64(calls)
	}
	return append(batches, batch.Heartbeat(batch.AtOnce(end.Add(heartbeatAhead))))
}

type scenario struct {
	batches    []batch.Batch
	perReceive int
	interval   time.Duration
	firePeriod time.Duration
	maxHeld    int64
}

type outcome struct {
	Windows []topologytest.LoggedWindow
	Late    []topologytest.LoggedLateness
	Calls   uint64
	Nodes   int
	Edges   int
}

type run struct {
	reader  *processingtest.LogReader
	store   *processingtest.CheckpointStore
	resumed processing.Resumed
}

func openAt(t *testing.T, log *processingtest.RetainedLog, from uint64) *processingtest.LogReader {
	t.Helper()
	reader, err := log.Open(processing.Position{Partition: partition, Sequence: from})
	if err != nil {
		t.Fatalf("open the log at %d (first retained %d): %v", from, log.FirstRetained(), err)
	}
	return reader
}

func (s *scenario) process(ctx context.Context, t *testing.T, r *run) *lastPublisher {
	t.Helper()
	clock := &clocktest.Stepping{
		At:   telemetrytest.Epoch(),
		Step: receiveStep,
	}
	r.reader.Clock, r.reader.PerReceive = clock, s.perReceive
	publisher := &lastPublisher{}
	pipeline, err := processing.NewPipeline(r.reader, r.resumed.Builder, publisher, r.store, clock,
		processing.Cadence{FirePeriod: s.firePeriod, MaxHeldBytes: s.maxHeld, CheckpointInterval: s.interval})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	pipeline.ContinueFrom(&r.resumed)
	if err := pipeline.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return publisher
}

func (s *scenario) uninterrupted(t *testing.T) outcome {
	t.Helper()
	log := processingtest.NewRetainedLog(partition, s.batches)
	store := processingtest.NewCheckpointStore(t, log)
	fresh, windows := restored(t, store)
	publisher := s.process(t.Context(), t, &run{
		reader:  openAt(t, log, 1),
		store:   store,
		resumed: fresh,
	})
	return observed(windows, publisher)
}

func observed(windows *topologytest.WindowLog, publisher *lastPublisher) outcome {
	return outcome{
		Windows: windows.Windows,
		Late:    windows.Late,
		Calls:   publisher.last.CallsTotal(),
		Nodes:   len(publisher.last.Nodes),
		Edges:   len(publisher.last.Edges),
	}
}

func (s *scenario) killed(t *testing.T, rng *rand.Rand, log *processingtest.RetainedLog,
) (*processingtest.CheckpointStore, map[uint64]topologytest.WindowLog) {
	t.Helper()
	fresh, windows := restored(t, processingtest.NewCheckpointStore(t, log))
	store := processingtest.NewCheckpointStore(t, log)
	reader := openAt(t, log, 1)
	windowsAt := map[uint64]topologytest.WindowLog{
		0: {},
	}
	store.OnBegin(func(*processing.CheckpointMeta) {
		windowsAt[uint64(len(reader.HandedOut()))] = topologytest.WindowLog{
			Windows: slices.Clone(windows.Windows),
			Late:    slices.Clone(windows.Late),
		}
	})
	ctx, kill := context.WithCancel(t.Context())
	defer kill()
	if rng.IntN(killInWriteOdd) == 0 {
		store.OnWrite(killOnWrite(rng, kill))
	}
	reader.KillAfter, reader.Kill = 1+rng.IntN(len(s.batches)/s.perReceive+2), kill
	s.process(ctx, t, &run{
		reader:  reader,
		store:   store,
		resumed: fresh,
	})
	if store.Unfinished() != 0 {
		t.Fatalf("%d checkpoint writers left open by the killed processor's pipeline", store.Unfinished())
	}
	return store, windowsAt
}

func killOnWrite(rng *rand.Rand, kill context.CancelFunc) func() error {
	writes, killAt := 0, 1+rng.IntN(maxInterval*maxPerReceive)
	return func() error {
		writes++
		if writes < killAt {
			return nil
		}
		kill()
		return context.Canceled
	}
}

func TestARestartedPipelinePublishesTheSameWindowsAsAnUninterruptedOne(t *testing.T) {
	rng := rand.New(rand.NewPCG(killSeed, killSeed))
	for index := range killScenarios {
		s := &scenario{
			batches:    randomJournal(t, rng),
			perReceive: 1 + rng.IntN(maxPerReceive),
			interval:   time.Duration(1+rng.IntN(maxInterval)) * receiveStep,
			firePeriod: firePeriods[rng.IntN(len(firePeriods))],
			maxHeld:    heldLimits[rng.IntN(len(heldLimits))],
		}
		want := s.uninterrupted(t)
		log := processingtest.NewRetainedLog(partition, s.batches)
		store, windowsAt := s.killed(t, rng, log)

		got, through := s.restarted(t, log, store, windowsAt)

		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("scenario %d: restarted after a checkpoint through %d of %d (-uninterrupted +restarted):\n%s",
				index, through, len(s.batches), diff)
		}
	}
}

func (s *scenario) restarted(t *testing.T, log *processingtest.RetainedLog, store *processingtest.CheckpointStore,
	windowsAt map[uint64]topologytest.WindowLog,
) (outcome, uint64) {
	t.Helper()
	resumed, windows := restored(t, store)
	through := resumed.Staked.After.Sequence
	before, found := windowsAt[through]
	if !found {
		t.Fatalf("restored through %d, which no checkpoint began at", through)
	}
	publisher := s.process(t.Context(), t, &run{
		reader:  openAt(t, log, through+1),
		store:   processingtest.NewCheckpointStore(t, log),
		resumed: resumed,
	})
	if publisher.last == nil {
		publisher.last = resumed.Builder.Snapshot()
	}
	windows.Windows = slices.Concat(before.Windows, windows.Windows)
	windows.Late = slices.Concat(before.Late, windows.Late)
	return observed(windows, publisher), through
}

func TestAKilledProcessorWithoutACheckpointRestartsFromTheFirstRecord(t *testing.T) {
	log := processingtest.NewRetainedLog(partition, randomJournal(t, rand.New(rand.NewPCG(1, 1))))
	store := processingtest.NewCheckpointStore(t, log)
	restored, err := processing.Restore(t.Context(), store, partition, new(processingtest.Limits()), telemetrytest.Epoch())

	if err != nil || restored.Found {
		t.Fatalf("Restore = %+v, %v; want a fresh start", restored, err)
	}
	if _, err := log.Open(restored.Meta.Position.Next()); err != nil {
		t.Errorf("the first record is not readable: %v", err)
	}
	if _, err := log.Open(restored.Meta.Position); !errors.Is(err, processingtest.ErrRetentionPassed) {
		t.Errorf("opening before the first record = %v, want ErrRetentionPassed", err)
	}
}
