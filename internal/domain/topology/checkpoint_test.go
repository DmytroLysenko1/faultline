package topology_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"iter"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	killSeed      = 20261113
	killScenarios = 300
	killSpanMax   = 30 * time.Second
)

type run struct {
	Windows    []topologytest.LoggedWindow
	Late       []topologytest.LoggedLateness
	Snapshots  []*topology.Snapshot
	Structures []bool
}

type journal struct {
	limits  topology.Limits
	batches []batch.Batch
	fires   []bool
	looks   []bool
}

func randomJournal(t *testing.T, rng *rand.Rand) journal {
	t.Helper()
	limits := smallLimits(rng)
	timed := slices.Concat(redBatches(t, rng, redScenario(rng)), variedBatches(t, rng))
	slices.SortStableFunc(timed, func(a, b batch.Batch) int {
		return a.ReceivedAt.Compare(b.ReceivedAt)
	})
	var stepped []batch.Batch
	for _, step := range topologytest.RandomSteps(t, rng) {
		stepped = append(stepped, batchAt(t, step.At+time.Duration(rng.Int64N(int64(killSpanMax))), step.Spans...))
	}
	batches := withHeartbeats(rng, interleave(rng, timed, stepped))
	built := journal{
		limits:  limits,
		batches: batches,
		fires:   make([]bool, len(batches)),
		looks:   make([]bool, len(batches)),
	}
	for i := range batches {
		built.fires[i], built.looks[i] = rng.IntN(3) == 0, rng.IntN(4) == 0
	}
	return built
}

func interleave(rng *rand.Rand, first, second []batch.Batch) []batch.Batch {
	out := make([]batch.Batch, 0, len(first)+len(second))
	for len(first) > 0 || len(second) > 0 {
		if len(second) == 0 || len(first) > 0 && rng.IntN(len(first)+len(second)) < len(first) {
			out, first = append(out, first[0]), first[1:]
			continue
		}
		out, second = append(out, second[0]), second[1:]
	}
	return out
}

const (
	variedCalls      = 60
	variedOperations = 9
	variedLatencyMax = int64(10 * time.Second)
	lateOneIn        = 4
	lateArrivalMin   = 35 * time.Second
	lateArrivalSpan  = 20 * time.Second
)

func variedBatches(t *testing.T, rng *rand.Rand) []batch.Batch {
	t.Helper()
	batches := make([]batch.Batch, 0, variedCalls)
	for i := range variedCalls {
		end := telemetrytest.Epoch().Add(time.Duration(rng.Int64N(int64(redWindowsSpan * redWindow))))
		arrival := end.Add(time.Duration(rng.Int64N(int64(redMaxDisplaced))))
		if rng.IntN(lateOneIn) == 0 {
			arrival = end.Add(lateArrivalMin + time.Duration(rng.Int64N(int64(lateArrivalSpan))))
		}
		pair := topologytest.TimedPair(t, uint64(1000+i), topologytest.RandomService(rng), topologytest.RandomService(rng), end,
			rng.IntN(redFailOneIn) == 0)
		latency := time.Duration(1 + rng.Int64N(variedLatencyMax))
		operation := fmt.Sprintf("GET /op/%d", rng.IntN(variedOperations))
		for k := range pair {
			pair[k].Interval = topologytest.Lasting(latency, end)
			pair[k].Operation.Name = operation
		}
		batches = append(batches, receivedAt(t, arrival, pair...))
	}
	return batches
}

func smallLimits(rng *rand.Rand) topology.Limits {
	limits := topologytest.Limits()
	pairing := topologytest.RandomLimits(rng)
	limits.PairingTTL, limits.MaxPending = pairing.TTL, pairing.MaxPending
	limits.TombstoneTTL, limits.MaxTombstones = pairing.TombstoneTTL, pairing.MaxTombstones
	limits.MaxNodes = 1 + rng.IntN(topologytest.ServiceCount)
	limits.MaxEdges = 1 + rng.IntN(6)
	limits.MaxSeries = 1 + rng.IntN(12)
	limits.MaxOperationsPerService = 1 + rng.IntN(3)
	limits.SketchEntries = 1 << (11 + rng.IntN(2))
	return limits
}

func withHeartbeats(rng *rand.Rand, batches []batch.Batch) []batch.Batch {
	out := make([]batch.Batch, 0, len(batches)+len(batches)/4)
	for _, received := range batches {
		out = append(out, received)
		if rng.IntN(4) == 0 {
			out = append(out, batch.Heartbeat(batch.AtOnce(received.ReceivedAt)))
		}
	}
	return append(out, batch.Heartbeat(batch.AtOnce(telemetrytest.Epoch().Add(time.Hour))))
}

func (j *journal) replay(t *testing.T, builder *topology.Builder, log *topologytest.WindowLog, from, to int) run {
	t.Helper()
	var observed run
	for i := from; i < to; i++ {
		builder.Follow(&j.batches[i], true)
		builder.Apply(&j.batches[i])
		if j.fires[i] {
			builder.Fire()
		}
		if j.looks[i] {
			observed.Structures = append(observed.Structures, builder.StructureChanged())
			observed.Snapshots = append(observed.Snapshots, builder.Snapshot())
		}
	}
	observed.Windows, observed.Late = log.Windows, log.Late
	return observed
}

func checkpointOf(t *testing.T, builder *topology.Builder) []byte {
	t.Helper()
	var out bytes.Buffer
	if err := builder.WriteCheckpoint(&out); err != nil {
		t.Fatalf("WriteCheckpoint: %v", err)
	}
	return out.Bytes()
}

func restored(t *testing.T, limits *topology.Limits, data []byte, from topology.Continuity) (*topology.Builder,
	*topologytest.WindowLog,
) {
	t.Helper()
	log := &topologytest.WindowLog{}
	builder, err := topology.RestoreBuilder(limits, bytes.NewReader(data), from, topology.WithWindowSink(log),
		topology.WithIncompleteSink(log))
	if err != nil {
		t.Fatalf("RestoreBuilder: %v", err)
	}
	return builder, log
}

func TestKilledProcessorProducesTheSameWindowsAsAnUninterruptedRun(t *testing.T) {
	rng := rand.New(rand.NewPCG(killSeed, killSeed))
	for scenario := range killScenarios {
		j := randomJournal(t, rng)
		whole, wholeLog := loggedBuilder(t, &j.limits)
		uninterrupted := j.replay(t, whole, wholeLog, 0, len(j.batches))

		killAt := 1 + rng.IntN(len(j.batches))
		first, firstLog := loggedBuilder(t, &j.limits)
		before := j.replay(t, first, firstLog, 0, killAt)
		data, continuity := checkpointOf(t, first), first.Continuity()
		j.replay(t, first, firstLog, killAt, min(len(j.batches), killAt+1+rng.IntN(5)))

		second, secondLog := restored(t, &j.limits, data, continuity)
		after := j.replay(t, second, secondLog, killAt, len(j.batches))

		got := run{
			Windows:    slices.Concat(before.Windows, after.Windows),
			Late:       slices.Concat(before.Late, after.Late),
			Snapshots:  slices.Concat(before.Snapshots, after.Snapshots),
			Structures: slices.Concat(before.Structures, after.Structures),
		}
		if diff := cmp.Diff(uninterrupted, got); diff != "" {
			t.Fatalf("scenario %d, killed after batch %d of %d: restart changed what was published "+
				"(-uninterrupted +restarted):\n%s", scenario, killAt, len(j.batches), diff)
		}
	}
}

func TestACheckpointIsAFunctionOfTheState(t *testing.T) {
	rng := rand.New(rand.NewPCG(killSeed+1, killSeed))
	for scenario := range killScenarios / 3 {
		j := randomJournal(t, rng)
		builder, log := loggedBuilder(t, &j.limits)
		j.replay(t, builder, log, 0, 1+rng.IntN(len(j.batches)))
		data := checkpointOf(t, builder)

		back, _ := restored(t, &j.limits, data, builder.Continuity())
		again := checkpointOf(t, back)

		if !bytes.Equal(data, again) {
			t.Fatalf("scenario %d: a restored builder writes a different checkpoint (%d vs %d bytes)",
				scenario, len(data), len(again))
		}
	}
}

func TestAnEmptyBuilderRestoresToAnEmptyBuilder(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())

	back, _ := restored(t, builderLimits(), checkpointOf(t, builder), topology.Continuity{})

	if diff := cmp.Diff(builder.Snapshot(), back.Snapshot()); diff != "" {
		t.Errorf("empty snapshot changed (-written +restored):\n%s", diff)
	}
}

func steadyCheckpoint(t *testing.T) []byte {
	t.Helper()
	builder, _ := steadyBuilder(t)
	return checkpointOf(t, builder)
}

func TestEveryShrunkLimitIsIncompatible(t *testing.T) {
	data := steadyCheckpoint(t)
	tests := []struct {
		name   string
		change func(*topology.Limits)
		want   []topology.LimitChange
	}{
		{
			name: "max pending",
			change: func(l *topology.Limits) {
				l.MaxPending--
			},
			want: []topology.LimitChange{
				{
					Field: "matcher.MaxPending",
					Now:   "99",
					Saved: "100",
				},
			},
		},
		{
			name: "max tombstones",
			change: func(l *topology.Limits) {
				l.MaxTombstones--
			},
			want: []topology.LimitChange{
				{
					Field: "tombstone.MaxTombstones",
					Now:   "99",
					Saved: "100",
				},
			},
		},
		{
			name: "max nodes",
			change: func(l *topology.Limits) {
				l.MaxNodes--
			},
			want: []topology.LimitChange{
				{
					Field: "traffic.MaxNodes",
					Now:   "99",
					Saved: "100",
				},
			},
		},
		{
			name: "max edges",
			change: func(l *topology.Limits) {
				l.MaxEdges--
			},
			want: []topology.LimitChange{
				{
					Field: "traffic.MaxEdges",
					Now:   "99",
					Saved: "100",
				},
			},
		},
		{
			name: "max series",
			change: func(l *topology.Limits) {
				l.MaxSeries--
			},
			want: []topology.LimitChange{
				{
					Field: "traffic.MaxSeries",
					Now:   "999",
					Saved: "1000",
				},
			},
		},
		{
			name: "max operations per service",
			change: func(l *topology.Limits) {
				l.MaxOperationsPerService--
			},
			want: []topology.LimitChange{
				{
					Field: "cardinality.MaxPerService",
					Now:   "49",
					Saved: "50",
				},
			},
		},
		{
			name: "sketch entries",
			change: func(l *topology.Limits) {
				l.SketchEntries /= 2
			},
			want: []topology.LimitChange{
				{
					Field: "sketch.MaxEntries",
					Now:   "32768",
					Saved: "65536",
				},
			},
		},
		{
			name: "window size",
			change: func(l *topology.Limits) {
				l.Windows.Size *= 2
			},
			want: []topology.LimitChange{
				{
					Field: "stream.Size",
					Now:   "20s",
					Saved: "10s",
					Exact: true,
				},
			},
		},
		{
			name: "watermark delay",
			change: func(l *topology.Limits) {
				l.Windows.Delay += time.Second
			},
			want: []topology.LimitChange{
				{
					Field: "stream.Delay",
					Now:   "31s",
					Saved: "30s",
					Exact: true,
				},
			},
		},
		{
			name: "allowed lateness",
			change: func(l *topology.Limits) {
				l.Windows.AllowedLateness += time.Second
			},
			want: []topology.LimitChange{
				{
					Field: "stream.AllowedLateness",
					Now:   "31s",
					Saved: "30s",
					Exact: true,
				},
			},
		},
		{
			name: "slack windows",
			change: func(l *topology.Limits) {
				l.Windows.SlackWindows++
			},
			want: []topology.LimitChange{
				{
					Field: "stream.SlackWindows",
					Now:   "3",
					Saved: "2",
					Exact: true,
				},
			},
		},
		{
			name: "pairing ttl",
			change: func(l *topology.Limits) {
				l.PairingTTL -= time.Second
			},
			want: []topology.LimitChange{
				{
					Field: "matcher.TTL",
					Now:   "9s",
					Saved: "10s",
				},
			},
		},
		{
			name: "tombstone ttl",
			change: func(l *topology.Limits) {
				l.TombstoneTTL -= time.Second
			},
			want: []topology.LimitChange{
				{
					Field: "matcher.TombstoneTTL",
					Now:   "59s",
					Saved: "1m0s",
				},
			},
		},
		{
			name: "two limits at once",
			change: func(l *topology.Limits) {
				l.MaxNodes--
				l.PairingTTL -= time.Second
			},
			want: []topology.LimitChange{
				{
					Field: "matcher.TTL",
					Now:   "9s",
					Saved: "10s",
				},
				{
					Field: "traffic.MaxNodes",
					Now:   "99",
					Saved: "100",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limits := builderLimits()
			tt.change(limits)

			_, err := topology.RestoreBuilder(limits, bytes.NewReader(data), topology.Continuity{})

			refusal, found := errors.AsType[*topology.LimitsError](err)
			if !found || !errors.Is(err, topology.ErrCheckpointIncompatible) {
				t.Fatalf("err = %v, want a LimitsError of ErrCheckpointIncompatible", err)
			}
			if diff := cmp.Diff(tt.want, refusal.Changes); diff != "" {
				t.Errorf("changed limits (-want +got):\n%s", diff)
			}
		})
	}
}

func TestALimitsErrorTellsBothValues(t *testing.T) {
	limits := builderLimits()
	limits.MaxNodes--

	_, err := topology.RestoreBuilder(limits, bytes.NewReader(steadyCheckpoint(t)), topology.Continuity{})

	want := "checkpoint is incompatible with the current limits: traffic.MaxNodes is 99, the checkpoint has 100"
	if err == nil || err.Error() != want {
		t.Errorf("err = %v, want %q", err, want)
	}
}

func TestRestoreIntoGrownLimitsContinuesLikeTheOriginal(t *testing.T) {
	tests := []struct {
		name   string
		change func(*topology.Limits)
	}{
		{name: "max pending", change: func(l *topology.Limits) { l.MaxPending *= 2 }},
		{name: "max tombstones", change: func(l *topology.Limits) { l.MaxTombstones *= 2 }},
		{name: "max nodes", change: func(l *topology.Limits) { l.MaxNodes *= 2 }},
		{name: "max edges", change: func(l *topology.Limits) { l.MaxEdges *= 2 }},
		{name: "max series", change: func(l *topology.Limits) { l.MaxSeries *= 2 }},
		{name: "max operations per service", change: func(l *topology.Limits) { l.MaxOperationsPerService *= 2 }},
		{name: "sketch entries", change: func(l *topology.Limits) { l.SketchEntries *= 4 }},
		{name: "every capacity at once", change: func(l *topology.Limits) {
			for _, capacity := range []*int{&l.MaxPending, &l.MaxTombstones, &l.MaxNodes, &l.MaxEdges, &l.MaxSeries,
				&l.MaxOperationsPerService, &l.SketchEntries} {
				*capacity *= 2
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := belowEveryLimit()
			original, originalLog, rest := steadyBuilderWith(t, &base)
			grown := belowEveryLimit()
			tt.change(&grown)
			upgraded, grownLog := restored(t, &grown, checkpointOf(t, original), original.Continuity())
			*originalLog = topologytest.WindowLog{}

			want, got := runSteady(original, originalLog, rest), runSteady(upgraded, grownLog, rest)

			if diff := cmp.Diff(want, got, ignoreCapacities()); diff != "" {
				t.Fatalf("grown limits changed what was published (-original +grown):\n%s", diff)
			}
		})
	}
}

func TestLongerTTLsAndAnotherEarlyFirePeriodAreAccepted(t *testing.T) {
	data := steadyCheckpoint(t)
	limits := builderLimits()
	limits.PairingTTL, limits.TombstoneTTL = 2*limits.PairingTTL, 2*limits.TombstoneTTL
	limits.EarlyFirePeriod /= 2

	if _, err := topology.RestoreBuilder(limits, bytes.NewReader(data), topology.Continuity{}); err != nil {
		t.Errorf("RestoreBuilder: %v", err)
	}
}

func belowEveryLimit() topology.Limits {
	limits := topologytest.Limits()
	limits.MaxTombstones = steadyTombstoneRoom
	return limits
}

const steadyTombstoneRoom = 1 << 16

func steadyBuilderWith(t *testing.T, limits *topology.Limits) (*topology.Builder, *topologytest.WindowLog,
	[]batch.Batch,
) {
	t.Helper()
	batches := steadyBatches(t, steadyWarmBatches+steadyRuns)
	builder, log := loggedBuilder(t, limits)
	for _, received := range batches[:steadyWarmBatches] {
		builder.Apply(&received)
		builder.Fire()
	}
	return builder, log, batches[steadyWarmBatches:]
}

func runSteady(builder *topology.Builder, log *topologytest.WindowLog, batches []batch.Batch) run {
	var observed run
	for i, received := range batches {
		builder.Apply(&received)
		builder.Fire()
		if i%10 == 0 {
			observed.Structures = append(observed.Structures, builder.StructureChanged())
			observed.Snapshots = append(observed.Snapshots, builder.Snapshot())
		}
	}
	observed.Windows, observed.Late = log.Windows, log.Late
	return observed
}

func ignoreCapacities() cmp.Option {
	return cmp.FilterPath(func(path cmp.Path) bool {
		name := path.Last().String()
		return name == ".Capacity" || name == ".Budget"
	}, cmp.Ignore())
}

func TestLimitsHashSeesEveryLimit(t *testing.T) {
	base := builderLimits()
	changes := []func(*topology.Limits){
		func(l *topology.Limits) { l.PairingTTL++ },
		func(l *topology.Limits) { l.TombstoneTTL++ },
		func(l *topology.Limits) { l.EarlyFirePeriod++ },
		func(l *topology.Limits) { l.Windows.Size++ },
		func(l *topology.Limits) { l.Windows.Delay++ },
		func(l *topology.Limits) { l.Windows.AllowedLateness++ },
		func(l *topology.Limits) { l.Windows.SlackWindows++ },
		func(l *topology.Limits) { l.MaxPending++ },
		func(l *topology.Limits) { l.MaxTombstones++ },
		func(l *topology.Limits) { l.MaxNodes++ },
		func(l *topology.Limits) { l.MaxEdges++ },
		func(l *topology.Limits) { l.MaxSeries++ },
		func(l *topology.Limits) { l.MaxOperationsPerService++ },
		func(l *topology.Limits) { l.SketchEntries++ },
	}
	if base.Hash() != builderLimits().Hash() {
		t.Fatalf("equal limits hash differently")
	}
	for i, change := range changes {
		changed := builderLimits()
		change(changed)
		if changed.Hash() == base.Hash() {
			t.Errorf("change %d does not move the hash", i)
		}
	}
}

func TestAnotherVersionIsIncompatible(t *testing.T) {
	tests := []struct {
		name  string
		args  uint32
		want  string
		newer bool
	}{
		{
			name: "a version older than the oldest readable one",
			args: 0,
			want: "version 0, want 1 to 2",
		},
		{
			name:  "a version of a newer image",
			args:  3,
			want:  "version 3, want 1 to 2",
			newer: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := steadyCheckpoint(t)
			binary.LittleEndian.PutUint32(data[4:], tt.args)

			_, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(data), topology.Continuity{})

			if !errors.Is(err, topology.ErrCheckpointIncompatible) || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want ErrCheckpointIncompatible with %q", err, tt.want)
			}
			if got := errors.Is(err, topology.ErrCheckpointNewer); got != tt.newer {
				t.Errorf("err = %v, ErrCheckpointNewer %t, want %t", err, got, tt.newer)
			}
		})
	}
}

const version1Image = "testdata/checkpoint-v1.bin"

func upgraded(t *testing.T) *ageing {
	t.Helper()
	image, err := os.ReadFile(version1Image)
	if err != nil {
		t.Fatalf("read the version 1 checkpoint: %v", err)
	}
	a := newAgeing(t)
	if a.Builder, err = topology.RestoreBuilder(&a.Limits, bytes.NewReader(image), topology.Continuity{}); err != nil {
		t.Fatalf("restore the version 1 checkpoint: %v", err)
	}
	a.Now = a.Now.Add(30 * time.Minute)
	return a
}

type keptByVersion1 struct {
	Caller, Callee  graph.Node
	Nodes           int
	Calls, Failed   []uint64
	Pairing         matcher.Stats
	Untimed, Finals uint64
	LastDataAt      time.Time
}

func (a *ageing) keptByVersion1() keptByVersion1 {
	a.t.Helper()
	snapshot := a.Builder.Snapshot()
	return keptByVersion1{
		Caller: a.Node("shop").Node,
		Callee: a.Node("pay").Node,
		Nodes:  len(snapshot.Nodes),
		Calls: lo.Map(snapshot.Edges, func(edge topology.EdgeView, _ int) uint64 {
			return edge.Calls
		}),
		Failed: lo.Map(snapshot.Edges, func(edge topology.EdgeView, _ int) uint64 {
			return edge.FailedCalls
		}),
		Pairing:    snapshot.PairingStats,
		Untimed:    snapshot.TrafficStats.Untimed,
		Finals:     snapshot.TrafficStats.Finals,
		LastDataAt: snapshot.LastDataAt,
	}
}

func TestAVersion1CheckpointKeepsEveryCounter(t *testing.T) {
	a := upgraded(t)
	want := keptByVersion1{
		Caller: graph.Node{
			ID:                    "svc:shop/shop",
			Service:               telemetrytest.Service("shop"),
			Handle:                2,
			UnansweredCalls:       2,
			UnansweredFailedCalls: 1,
		},
		Callee: graph.Node{
			ID:      "svc:shop/pay",
			Service: telemetrytest.Service("pay"),
			Handle:  3,
			Served:  43,
		},
		Nodes:  4,
		Calls:  []uint64{40, 41},
		Failed: []uint64{0, 4},
		Pairing: matcher.Stats{
			Observed:      169,
			Matched:       81,
			Duplicate:     1,
			Unpairable:    1,
			Expired:       3,
			ExpiredCaller: 2,
			Pending:       2,
		},
		Untimed: 1,
		Finals:  309,
	}
	if diff := cmp.Diff(want, a.keptByVersion1()); diff != "" {
		t.Errorf("kept by the version 1 checkpoint (-want +got):\n%s", diff)
	}
}

func TestTheHalvesThatWaitedInAVersion1CheckpointExpire(t *testing.T) {
	a := upgraded(t)
	a.Receive(a.idle()...)
	got := a.keptByVersion1()
	want := [4]uint64{3, 2, 5, 3}
	if diff := cmp.Diff(want, [4]uint64{
		got.Caller.UnansweredCalls,
		got.Caller.UnansweredFailedCalls,
		got.Pairing.Expired,
		got.Pairing.ExpiredCaller,
	}); diff != "" {
		t.Errorf("[unanswered, unanswered failed, expired, expired callers] (-want +got):\n%s", diff)
	}
}

func TestTheEdgesOfAVersion1CheckpointAgeFromTheFirstBatch(t *testing.T) {
	a := upgraded(t)
	a.want("right after the upgrade", graph.Active)
	a.During(5*time.Minute+batchEvery, a.idle)
	a.want("11 batches, 300 s", graph.Active)
	a.During(batchEvery, a.idle)
	a.want("12 batches, 330 s", graph.Inactive)
}

func TestTheFirstReturnAfterTheUpgradeIsMarked(t *testing.T) {
	a := upgraded(t)
	a.During(6*time.Minute, a.others)
	a.want("silent for 6m since the upgrade", graph.Unknown)
	if got := a.Node("shop").SilentSince; !got.IsZero() {
		t.Errorf("silent since the upgrade: silent since %v, want nothing", got)
	}
	a.During(5*time.Minute, a.idle)
	a.want("back for 5m", graph.Unknown)
	a.During(2*batchEvery, a.idle)
	a.want("back for 6m", graph.Inactive)
}

func TestACalleeSilentSinceTheUpgradeIsNoProof(t *testing.T) {
	a := upgraded(t)
	a.returnsAfterSixMinutes(a.callerOnly)
}

func TestACallerSilentSinceTheUpgradeIsNoProof(t *testing.T) {
	a := upgraded(t)
	a.returnsAfterSixMinutes(a.calleeOnly)
}

func TestTheClockIsAFunctionOfTheJournal(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20 {
		a := newAgeing(t)
		uninterrupted := newTestBuilder(t, builderLimits())
		a.Builder.Traffic.Continuity = longKnown()
		uninterrupted.Traffic.Continuity = longKnown()
		for range 200 {
			a.Now = a.Now.Add(seconds(rng.IntN(120) - 20))
			received := a.Batch(a.called()...)
			if rng.IntN(3) == 0 {
				received = new(batch.Heartbeat(batch.AtOnce(a.Now)))
			}
			a.Builder.Apply(received)
			uninterrupted.Apply(received)
			if rng.IntN(20) == 0 {
				a.Restart()
			}
		}
		if uninterrupted.Graph.Observed.Pauses.ResumedAt == 0 {
			t.Fatal("the journal has no pause")
		}
		if diff := cmp.Diff(uninterrupted.Graph.Observed, a.Builder.Graph.Observed); diff != "" {
			t.Fatalf("clock (-uninterrupted +restarted):\n%s", diff)
		}
		if diff := cmp.Diff(uninterrupted.Snapshot(), a.Builder.Snapshot()); diff != "" {
			t.Fatalf("snapshot (-uninterrupted +restarted):\n%s", diff)
		}
	}
}

func TestFailedCallsAndPublicationsDoNotChangeAReplay(t *testing.T) {
	rng := rand.New(rand.NewPCG(21, 22))
	seen := map[graph.Status]int{}
	for round := range 20 {
		a := newAgeing(t)
		uninterrupted := newTestBuilder(t, builderLimits())
		for range 400 {
			a.Now = a.Now.Add(seconds(rng.IntN(150) - 20))
			received := a.randomRecord(rng)
			a.Builder.Apply(received)
			uninterrupted.Apply(received)
			if rng.IntN(7) == 0 {
				a.Builder.Fire()
				a.Builder.Snapshot()
			}
			if rng.IntN(20) == 0 {
				a.Restart()
			}
			want, got := agedOf(uninterrupted), agedOf(a.Builder)
			if diff := cmp.Diff(want, got); diff != "" {
				t.Fatalf("round %d (-uninterrupted +restarted):\n%s", round, diff)
			}
			for _, status := range got.Statuses {
				seen[status]++
			}
		}
	}
	if seen[graph.Active] == 0 || seen[graph.Unconfirmed] == 0 || seen[graph.Unknown] == 0 {
		t.Errorf("statuses compared %v, want active, unconfirmed and unknown among them", seen)
	}
}

type aged struct {
	Clock    clock.Observed
	Evidence []graph.Evidence
	Statuses []graph.Status
}

func agedOf(builder *topology.Builder) aged {
	return aged{
		Clock:    builder.Graph.Observed,
		Evidence: slices.Clone(builder.Graph.Evidence),
		Statuses: lo.Map(builder.Snapshot().Edges, func(edge topology.EdgeView, _ int) graph.Status {
			return edge.Status
		}),
	}
}

func (a *ageing) randomRecord(rng *rand.Rand) *batch.Batch {
	now := a.Now
	defer func() {
		a.Now = now
	}()
	if rng.IntN(5) == 0 {
		a.Now = a.Now.Add(seconds(rng.IntN(1200) - 600))
	}
	if rng.IntN(4) == 0 {
		return new(batch.Heartbeat(batch.AtOnce(a.Now)))
	}
	feeds := []func() []span.Span{
		a.called,
		a.idle,
		a.failing,
		a.others,
		func() []span.Span {
			return a.with(a.Unanswered("shop"))
		},
	}
	return a.Batch(feeds[rng.IntN(len(feeds))]()...)
}

func TestADamagedCheckpointIsRejected(t *testing.T) {
	data := steadyCheckpoint(t)
	rng := rand.New(rand.NewPCG(killSeed, 3))
	damaged := [][]byte{
		data[:len(data)-1],
		data[:len(data)/2],
		append(slices.Clone(data), 0),
		nil,
	}
	for range 200 {
		flipped := slices.Clone(data)
		flipped[rng.IntN(len(flipped))] ^= byte(1 + rng.IntN(255))
		damaged = append(damaged, flipped)
	}
	for i, input := range damaged {
		_, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(input), topology.Continuity{})
		if !errors.Is(err, topology.ErrCheckpointCorrupt) && !errors.Is(err, topology.ErrCheckpointIncompatible) {
			t.Errorf("damage %d: err = %v, want a corrupt or incompatible checkpoint", i, err)
		}
	}
}

func TestWhatIsNoCheckpointIsCorruptAndNotOfAnotherVersion(t *testing.T) {
	for name, input := range map[string][]byte{
		"an empty object":          nil,
		"an object of other bytes": []byte("other bytes"),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(input), topology.Continuity{})
			if !errors.Is(err, topology.ErrCheckpointCorrupt) || errors.Is(err, topology.ErrCheckpointIncompatible) {
				t.Errorf("err = %v, want only %v", err, topology.ErrCheckpointCorrupt)
			}
		})
	}
}

const (
	checkpointHeaderBytes = 8
	chunkTagBytes         = 1
	chunkFrameBytes       = 5
	chunkCRCBytes         = 4
)

type chunk struct {
	Start int
	CRC   int
	End   int
}

func (c chunk) length() int {
	return c.CRC - c.Start - chunkFrameBytes
}

func (c chunk) resize(image []byte, length int) {
	binary.LittleEndian.PutUint32(image[c.Start+chunkTagBytes:], uint32(length))
}

func chunks(image []byte) iter.Seq[chunk] {
	return func(yield func(chunk) bool) {
		for start := checkpointHeaderBytes; start+chunkFrameBytes <= len(image); {
			crc := start + chunkFrameBytes + int(binary.LittleEndian.Uint32(image[start+chunkTagBytes:]))
			found := chunk{
				Start: start,
				CRC:   crc,
				End:   crc + chunkCRCBytes,
			}
			if found.End > len(image) || !yield(found) {
				return
			}
			start = found.End
		}
	}
}

func reseal(data []byte) []byte {
	out := slices.Clone(data)
	for c := range chunks(out) {
		sum := crc32.Checksum(out[c.Start:c.CRC], crc32.MakeTable(crc32.Castagnoli))
		binary.LittleEndian.PutUint32(out[c.CRC:], sum)
	}
	return out
}

func mirroredBuilder(tb testing.TB, count int) *topology.Builder {
	tb.Helper()
	builder, err := topology.NewBuilder(builderLimits(), telemetrytest.Epoch())
	if err != nil {
		tb.Fatalf("NewBuilder: %v", err)
	}
	for _, received := range steadyBatches(tb, count) {
		spans := slices.Clone(received.Spans)
		slices.Reverse(spans)
		mirrored, err := batch.New(spans, received.ReceivedAt)
		if err != nil {
			tb.Fatalf("batch.New: %v", err)
		}
		builder.Apply(&mirrored)
	}
	return builder
}

func sections(data []byte) ([]byte, [][]byte) {
	var split [][]byte
	start := checkpointHeaderBytes
	for c := range chunks(data) {
		if c.length() == 0 {
			split = append(split, data[start:c.End])
			start = c.End
		}
	}
	return data[:checkpointHeaderBytes], split
}

func TestTheStoredTagsOfTheSections(t *testing.T) {
	steady, _ := steadyBuilder(t)
	_, parts := sections(writeTB(t, steady))
	got := lo.Map(parts, func(part []byte, _ int) checkpoint.Tag {
		return checkpoint.Tag(part[0])
	})
	if diff := cmp.Diff([]checkpoint.Tag{1, 2, 3, 4, 5}, got); diff != "" {
		t.Errorf("section tags in a checkpoint (-want +got):\n%s", diff)
	}
}

func TestTheCheckpointSectionsAreTheOnesTheBuilderWrites(t *testing.T) {
	steady, _ := steadyBuilder(t)

	err := checkpoint.Walk(bytes.NewReader(writeTB(t, steady)), topology.CheckpointSections()...)

	if err != nil {
		t.Fatalf("Walk with CheckpointSections: %v", err)
	}
}

func TestTheCheckpointOf18000EdgesGrowsBySevenPercentAtMost(t *testing.T) {
	const (
		callers       = 20
		callees       = 900
		version1Bytes = 1_683_882
		atMost        = version1Bytes + version1Bytes*7/100
		aYear         = 365 * 86_400
	)
	limits := graphLimits(1_000, 20_000)
	limits.MaxSeries, limits.MaxPending, limits.MaxTombstones = 100_000, 100_000, 100_000
	a := topologytest.NewAgeing(t, *limits)
	for caller := range callers {
		a.After(10*time.Second, func() []span.Span {
			return lo.FlatMap(lo.Range(1_000), func(call, _ int) []span.Span {
				return a.Pair(fmt.Sprintf("c%d", caller), fmt.Sprintf("s%d", call%callees))
			})
		})
	}
	a.DuringEvery(10*time.Minute, 20*time.Minute, func() []span.Span {
		return a.Pair("c0", "s0")
	})
	markEverythingAt(a.Builder.Graph, aYear)
	if edges := len(a.Builder.Graph.Edges); edges != callers*callees {
		t.Fatalf("%d edges, want %d", edges, callers*callees)
	}
	if size := len(writeTB(t, a.Builder)); size > atMost {
		t.Errorf("a checkpoint of %d bytes, want at most %d", size, atMost)
	}
}

func spliced(first, second []byte, section int) []byte {
	header, own := sections(first)
	_, other := sections(second)
	out := slices.Clone(header)
	for i := range own {
		part := own[i]
		if i == section {
			part = other[i]
		}
		out = append(out, part...)
	}
	return out
}

func writeTB(tb testing.TB, builder *topology.Builder) []byte {
	tb.Helper()
	var out bytes.Buffer
	if err := builder.WriteCheckpoint(&out); err != nil {
		tb.Fatalf("WriteCheckpoint: %v", err)
	}
	return out.Bytes()
}

func TestSectionsFromAnotherBuilderAreRefused(t *testing.T) {
	steady, _ := steadyBuilder(t)
	own, other := writeTB(t, steady), writeTB(t, mirroredBuilder(t, steadyWarmBatches))
	_, parts := sections(own)
	if len(parts) != 5 {
		t.Fatalf("%d sections, want 5", len(parts))
	}
	for _, section := range []int{3, 4} {
		_, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(spliced(own, other, section)), topology.Continuity{})
		if !errors.Is(err, topology.ErrCheckpointCorrupt) {
			t.Errorf("section %d from another builder: err = %v, want ErrCheckpointCorrupt", section+1, err)
		}
	}
}

type forgedImage struct {
	name    string
	image   []byte
	wantErr error
}

func forgedImages(tb testing.TB) []forgedImage {
	tb.Helper()
	forgeries := []struct {
		name    string
		forge   func(builder *topology.Builder)
		wantErr error
	}{
		{
			name: "arrivals ran for 292 years since the test epoch",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Arrivals.Elapsed = math.MaxInt64
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "arrivals started before year 0",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Arrivals.Epoch = time.Unix(math.MinInt32<<8, 0)
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "the graph is older than its clock",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Elapsed = math.MaxUint32 * time.Second
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "the pairing clock ran for 292 years since the test epoch",
			forge: func(builder *topology.Builder) {
				builder.Matcher.Clock.Elapsed = math.MaxInt64
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "a tombstone outlives its ttl",
			forge: func(builder *topology.Builder) {
				closed := &builder.Matcher.Tombstones
				closed.Ring[(closed.Head+closed.Size-1)%len(closed.Ring)].Deadline += 1_000 * time.Hour
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "arrivals ten minutes before the end of their range",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Arrivals.Epoch = time.Unix(clock.LatestUnix, 0).Add(
					-10*time.Minute - builder.Graph.Observed.Arrivals.Elapsed)
			},
		},
		{
			name: "arrivals with ten years of room",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Arrivals.Epoch = time.Unix(0, 0).UTC()
				builder.Graph.Observed.Arrivals.Elapsed = clock.LongestRun
			},
		},
		{
			name: "the graph age with ten years of room",
			forge: func(builder *topology.Builder) {
				observed := &builder.Graph.Observed
				observed.Arrivals.Epoch = time.Unix(0, 0).UTC()
				observed.Arrivals.Elapsed = clock.LongestAgeing
				observed.SeenAt, observed.Elapsed = clock.LongestAgeing, clock.LongestAgeing
			},
		},
		{
			name: "the pairing clock with ten years of room",
			forge: func(builder *topology.Builder) {
				builder.Matcher.Clock.Epoch = time.Unix(0, 0).UTC()
				builder.Matcher.Clock.Elapsed = clock.LongestRun
			},
		},
		{
			name: "arrivals two days before the end of their room",
			forge: func(builder *topology.Builder) {
				arrivals := &builder.Graph.Observed.Arrivals
				arrivals.Elapsed = clock.LongestRun - 2*day
				arrivals.Epoch = time.Unix(0, 0).UTC().Add(time.Hour - arrivals.Elapsed)
			},
		},
		{
			name: "arrivals at the end of their range",
			forge: func(builder *topology.Builder) {
				builder.Graph.Observed.Arrivals.Epoch = time.Unix(0, 0).UTC()
				builder.Graph.Observed.Arrivals.Elapsed = math.MaxInt64
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name: "the pairing clock at the end of its range",
			forge: func(builder *topology.Builder) {
				*builder = *newTestBuilder(tb, builderLimits())
				builder.Matcher.Clock = clock.Stopwatch{
					Epoch:   time.Unix(0, 0).UTC(),
					Started: true,
					Elapsed: math.MaxInt64,
				}
			},
			wantErr: topology.ErrCheckpointCorrupt,
		},
	}
	steady, _ := steadyBuilder(tb)
	stored := writeTB(tb, steady)
	images := []forgedImage{
		{
			name:    "a watermark in year 9999",
			image:   writeTB(tb, watermarkInYear9999(tb)),
			wantErr: topology.ErrCheckpointCorrupt,
		},
		{
			name:    "a window of an edge the book does not name",
			image:   forgottenEdge(tb),
			wantErr: topology.ErrCheckpointCorrupt,
		},
	}
	for _, forgery := range forgeries {
		builder, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(stored), topology.Continuity{})
		if err != nil {
			tb.Fatalf("restore the steady checkpoint: %v", err)
		}
		forgery.forge(builder)
		images = append(images, forgedImage{
			name:    forgery.name,
			image:   writeTB(tb, builder),
			wantErr: forgery.wantErr,
		})
	}
	return images
}

func watermarkInYear9999(tb testing.TB) *topology.Builder {
	tb.Helper()
	builder := newTestBuilder(tb, builderLimits())
	forged := batch.Heartbeat(batch.AtOnce(telemetrytest.Epoch()))
	forged.ReceivedAt = time.Date(9999, time.January, 1, 0, 0, 0, 0, time.UTC)
	builder.Apply(&forged)
	return builder
}

func forgottenEdge(tb testing.TB) []byte {
	tb.Helper()
	a := topologytest.NewAgeing(tb, topologytest.Limits())
	a.Receive(a.Pair("api", "db")...)
	a.During(2*time.Minute, func() []span.Span {
		return append(a.Pair("shop", "api"), a.Pair("pay", "db")...)
	})
	nodes := a.Builder.Graph.Nodes
	api, pay := nodes[telemetrytest.Service("api")].Handle, nodes[telemetrytest.Service("pay")].Handle
	for _, edge := range a.Builder.Graph.Edges {
		if edge.Callee == api {
			edge.Callee = pay
		}
	}
	named := slices.Concat(storedService("shop"), storedService("api"), []byte{byte(api)})
	return replaceOnce(tb, writeTB(tb, a.Builder), named, []byte{0, 0, 0})
}

func storedService(name string) []byte {
	service := telemetrytest.Service(name)
	stored := []byte{1}
	for _, text := range []string{service.Namespace, service.Name} {
		stored = append(binary.AppendUvarint(stored, uint64(len(text))), text...)
	}
	return stored
}

func replaceOnce(tb testing.TB, image, stored, forged []byte) []byte {
	tb.Helper()
	found := bytes.Index(image, stored)
	if found < 0 || bytes.Count(image, stored) != 1 {
		tb.Fatalf("%d copies of %q in the checkpoint, want 1", bytes.Count(image, stored), stored)
	}
	resized := slices.Clone(image)
	for c := range chunks(image) {
		if c.Start < found && found < c.End {
			c.resize(resized, c.length()+len(forged)-len(stored))
		}
	}
	return reseal(bytes.Replace(resized, stored, forged, 1))
}

type clocks struct {
	Data    time.Duration
	Pairing time.Duration
}

func clocksOf(builder *topology.Builder) clocks {
	return clocks{
		Data:    builder.Graph.Observed.Elapsed,
		Pairing: builder.Matcher.Clock.Elapsed,
	}
}

func restorable(builder *topology.Builder) bool {
	return builder.Graph.Observed.Arrivals.Elapsed <= clock.LongestRun &&
		builder.Graph.Observed.Elapsed <= clock.LongestAgeing &&
		builder.Matcher.Clock.Elapsed <= clock.LongestRun
}

func runsOnFrom(arrivals *clock.Stopwatch) time.Time {
	reached, epoch := arrivals.Now(), telemetrytest.Epoch()
	lastDay := time.Unix(clock.LatestUnix, 0).Add(-day)
	if !arrivals.Started || reached.After(lastDay) {
		return epoch
	}
	if reached.Before(epoch) && arrivals.Epoch.Add(clock.LongestRun).After(epoch) {
		return epoch
	}
	return reached
}

func mustRunOn(t *testing.T, builder *topology.Builder) {
	t.Helper()
	const fed = 5 * time.Minute
	a := newAgeing(t)
	a.Builder, a.Now = builder, runsOnFrom(&builder.Graph.Observed.Arrivals)
	before := clocksOf(builder)
	a.During(batchEvery, a.calledWithoutTimes)
	a.After(time.Hour, a.called)
	a.During(fed, a.called)
	builder.Fire()
	after := clocksOf(builder)
	if after.Data-before.Data < fed || after.Pairing-before.Pairing < fed {
		t.Errorf("a clock of an accepted checkpoint gains less than the %s it was fed: %+v, then %+v", fed, before, after)
	}
	if restorable(builder) {
		a.Restart()
	}
}

func TestAForgedCheckpointIsRefusedOrRunsOn(t *testing.T) {
	for _, tt := range forgedImages(t) {
		t.Run(tt.name, func(t *testing.T) {
			builder, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(tt.image), topology.Continuity{})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil {
				mustRunOn(t, builder)
			}
		})
	}
}

func mustRunOnOrBeRefused(t *testing.T, image []byte) {
	t.Helper()
	if builder, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(image), topology.Continuity{}); err == nil {
		mustRunOn(t, builder)
	}
}

func FuzzCheckpointDecode(f *testing.F) {
	steady, _ := steadyBuilder(f)
	own, other := writeTB(f, steady), writeTB(f, mirroredBuilder(f, steadyWarmBatches))
	version1, err := os.ReadFile(version1Image)
	if err != nil {
		f.Fatalf("read the version 1 checkpoint: %v", err)
	}
	seeds := lo.Map(forgedImages(f), func(forged forgedImage, _ int) []byte {
		return forged.image
	})
	seeds = append(seeds, own, other, version1)
	_, parts := sections(own)
	for section := range parts {
		seeds = append(seeds, spliced(own, other, section))
	}
	for _, seed := range seeds {
		f.Add(seed, uint16(0), byte(0))
	}
	f.Fuzz(func(t *testing.T, data []byte, at uint16, flip byte) {
		mutated := slices.Clone(data)
		if len(mutated) > 0 {
			mutated[int(at)%len(mutated)] ^= flip
		}
		mustRunOnOrBeRefused(t, mutated)
		if resealed := reseal(mutated); !bytes.Equal(resealed, mutated) {
			mustRunOnOrBeRefused(t, resealed)
		}
	})
}

func BenchmarkWriteCheckpoint(b *testing.B) {
	builder, _ := steadyBuilder(b)
	var out bytes.Buffer
	for b.Loop() {
		out.Reset()
		if err := builder.WriteCheckpoint(&out); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(out.Len()), "bytes")
}

func BenchmarkRestoreBuilder(b *testing.B) {
	builder, _ := steadyBuilder(b)
	var out bytes.Buffer
	if err := builder.WriteCheckpoint(&out); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := topology.RestoreBuilder(builderLimits(), bytes.NewReader(out.Bytes()), topology.Continuity{}); err != nil {
			b.Fatal(err)
		}
	}
}
