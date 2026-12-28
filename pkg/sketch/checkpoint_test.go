package sketch_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
)

const (
	pressureSketches   = 24
	pressureBudget     = 4096
	pressureSeed       = 20261113
	pressureScenarios  = 40
	pressureSteps      = 20_000
	pressureRelease    = 2_000
	warmupSteps        = 12_000
	restoredSteps      = 1_500
	fullArenaSteps     = 1_500
	restoredRelease    = 400
	roomyBudget        = 8 * pressureBudget
	pressureMagnitudes = 40
	arenaSection       = checkpoint.Tag(1)
	wideBudget         = 1 << 18
	wideSketches       = 512
	wideSamples        = 200_000
	wideMagnitudes     = 40
	heavyBin           = 1_000
	heavySamples       = 20_000
	wideCheckpointHash = "ab1d73851266aa9d96bf01c38e8b48699392a0e6161bd5559564797b5c4a4828"
)

type workload struct {
	arena    *sketch.Arena
	sketches []sketch.Sketch
}

func (w *workload) step(rng *rand.Rand, releaseEvery int) {
	target := &w.sketches[rng.IntN(len(w.sketches))]
	if rng.IntN(releaseEvery) == 0 {
		w.arena.Release(target)
		return
	}
	magnitude := int64(1) << rng.IntN(pressureMagnitudes)
	w.arena.Add(target, magnitude+rng.Int64N(magnitude)-1)
}

func (w *workload) liveThroughAFullArena(rng *rand.Rand) (filled sketch.ArenaStats) {
	for range restoredSteps {
		w.step(rng, restoredRelease)
	}
	fillers := fillArena(w.arena)
	filled = w.arena.Stats
	for range fullArenaSteps {
		w.step(rng, restoredRelease)
	}
	releaseAll(w.arena, fillers)
	return filled
}

func (w *workload) observe() any {
	type observed struct {
		Stats       sketch.ArenaStats
		Counts      []uint64
		Percentiles []sketch.Percentiles
	}
	got := observed{Stats: w.arena.Stats}
	for i := range w.sketches {
		percentiles, _ := w.arena.Percentiles(&w.sketches[i])
		got.Counts = append(got.Counts, w.sketches[i].Count)
		got.Percentiles = append(got.Percentiles, percentiles)
	}
	return got
}

func (w *workload) checkpoint(t *testing.T) []byte {
	t.Helper()
	sketch.AssertFreeListsHoldTheRest(t, w.arena)
	var out bytes.Buffer
	writer := checkpoint.NewWriter(&out, 1)
	writer.Begin(arenaSection)
	w.arena.WriteCheckpoint(writer)
	for i := range w.sketches {
		w.arena.WriteSketch(writer, &w.sketches[i])
	}
	writer.End()
	if err := writer.Err(); err != nil {
		t.Fatalf("write: %v", err)
	}
	return out.Bytes()
}

func restoreWorkload(budget int, data []byte, sketches int) (*workload, error) {
	reader := checkpoint.NewReader(bytes.NewReader(data))
	reader.Begin(arenaSection)
	restore, err := sketch.RestoreArena(budget, reader)
	if err != nil {
		return nil, err
	}
	restored := &workload{
		arena:    restore.Arena,
		sketches: make([]sketch.Sketch, sketches),
	}
	for i := range restored.sketches {
		restore.ReadSketch(reader, &restored.sketches[i])
	}
	restore.Finish(reader)
	reader.End()
	return restored, reader.Finish()
}

func TestARestoredArenaContinuesLikeTheOriginal(t *testing.T) {
	rng := rand.New(rand.NewPCG(pressureSeed, pressureSeed))
	droppedByFull := uint64(0)
	for scenario := range pressureScenarios {
		original := newWorkload(t, pressureBudget)
		for range rng.IntN(warmupSteps) {
			original.step(rng, restoredRelease)
		}
		written := original.checkpoint(t)
		restored, err := restoreWorkload(pressureBudget, written, pressureSketches)
		if err != nil {
			t.Fatalf("scenario %d: restore: %v", scenario, err)
		}
		if !bytes.Equal(written, restored.checkpoint(t)) {
			t.Fatalf("scenario %d: the restored arena writes other bytes: free lists or blocks moved", scenario)
		}
		if diff := cmp.Diff(original.observe(), restored.observe()); diff != "" {
			t.Fatalf("scenario %d: restore changed the arena (-original +restored):\n%s", scenario, diff)
		}
		seed := rng.Uint64()
		filled := original.liveThroughAFullArena(rand.New(rand.NewPCG(seed, 1)))
		restored.liveThroughAFullArena(rand.New(rand.NewPCG(seed, 1)))
		after := original.arena.Stats
		if after.CollapsedAdds == filled.CollapsedAdds {
			t.Fatalf("scenario %d: the full arena collapsed no sample: %+v, then %+v", scenario, filled, after)
		}
		droppedByFull += after.DroppedSamples - filled.DroppedSamples
		if diff := cmp.Diff(original.observe(), restored.observe()); diff != "" {
			t.Fatalf("scenario %d: the restored arena diverged (-original +restored):\n%s", scenario, diff)
		}
		if !bytes.Equal(original.checkpoint(t), restored.checkpoint(t)) {
			t.Fatalf("scenario %d: the restored arena placed its blocks elsewhere after the same steps", scenario)
		}
	}
	if droppedByFull == 0 {
		t.Error("no scenario dropped a sample once its arena was full")
	}
}

func TestTheBytesOfALargeCheckpointStayTheSame(t *testing.T) {
	arena, err := sketch.NewArena(wideBudget)
	if err != nil {
		t.Fatal(err)
	}
	large := &workload{
		arena:    arena,
		sketches: make([]sketch.Sketch, wideSketches),
	}
	rng := rand.New(rand.NewPCG(pressureSeed, 3))
	for range wideSamples {
		magnitude := int64(1) << rng.IntN(wideMagnitudes)
		arena.Add(&large.sketches[rng.IntN(wideSketches)], magnitude+rng.Int64N(magnitude))
	}
	for range heavySamples {
		arena.Add(&large.sketches[0], heavyBin)
	}

	written := large.checkpoint(t)

	sum := sha256.Sum256(written)
	if got := hex.EncodeToString(sum[:]); got != wideCheckpointHash {
		t.Errorf("sha256 of %d bytes = %s, want %s", len(written), got, wideCheckpointHash)
	}
}

func TestAnArenaRestoresIntoALargerBudget(t *testing.T) {
	rng := rand.New(rand.NewPCG(pressureSeed, 2))
	original := newWorkload(t, pressureBudget)
	for range pressureSteps {
		original.step(rng, pressureRelease)
	}

	if original.arena.Stats.DroppedSamples == 0 {
		t.Fatalf("the workload never filled the small arena: %+v", original.arena.Stats)
	}
	grown, err := restoreWorkload(roomyBudget, original.checkpoint(t), pressureSketches)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}

	want, got := original.observe(), grown.observe()
	if diff := cmp.Diff(want, got, cmp.FilterPath(func(path cmp.Path) bool {
		return path.Last().String() == ".Budget"
	}, cmp.Ignore())); diff != "" {
		t.Errorf("growing the budget changed the sketches (-original +grown):\n%s", diff)
	}
	if grown.arena.Stats.Budget != roomyBudget {
		t.Errorf("budget = %d, want %d", grown.arena.Stats.Budget, roomyBudget)
	}
	dropped := grown.arena.Stats.DroppedSamples
	for range pressureSteps {
		grown.step(rng, pressureRelease)
	}
	if grown.arena.Stats.DroppedSamples != dropped {
		t.Errorf("the grown arena dropped %d samples: its new part never joined the free lists",
			grown.arena.Stats.DroppedSamples-dropped)
	}
	for i := range grown.sketches {
		grown.arena.Release(&grown.sketches[i])
	}
	if grown.arena.Stats.InUse != 0 {
		t.Errorf("after releasing every sketch %d entries stay in use", grown.arena.Stats.InUse)
	}
	assertFullWidthSketchesTakeTheWholeBudget(t, grown.arena)
}

func TestASmallerBudgetIsRejected(t *testing.T) {
	original := newWorkload(t, pressureBudget)

	_, err := restoreWorkload(pressureBudget/2, original.checkpoint(t), pressureSketches)

	if !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Errorf("err = %v, want a refused budget", err)
	}
}

func newWorkload(t *testing.T, budget int) *workload {
	t.Helper()
	arena, err := sketch.NewArena(budget)
	if err != nil {
		t.Fatalf("NewArena: %v", err)
	}
	return &workload{
		arena:    arena,
		sketches: make([]sketch.Sketch, pressureSketches),
	}
}
