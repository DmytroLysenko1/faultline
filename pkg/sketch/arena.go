package sketch

import (
	"errors"
	"fmt"
	"math/bits"
	"slices"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var (
	ErrInvalidBudget = errors.New("invalid sketch entry budget")
	ErrNotPowerOfTwo = errors.New("must be a power of two")
)

const FieldMaxEntries fielderr.Name = "sketch.MaxEntries"

const (
	mappingBytes     = 16 << 10
	overheadBytes    = 64 << 10
	maxBudgetEntries = 1 << 28

	MinServedEntries = 1 << 20

	arenaInCheckpoint checkpoint.PermilleOfHeap = 1340
)

type Percentiles struct {
	P50 int64
	P95 int64
	P99 int64
}

type ArenaStats struct {
	Budget            int
	InUse             int
	CollapsedAdds     uint64
	CollapsedSketches uint64
	DroppedSamples    uint64
}

type Arena struct {
	mapping     mapping
	blocks      buddy
	generations generations
	Stats       ArenaStats
}

func NewArena(maxEntries int) (*Arena, error) {
	if err := ValidateBudget(maxEntries); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidBudget, err)
	}
	return &Arena{
		mapping:     newMapping(),
		blocks:      newBuddy(maxEntries),
		generations: newGenerations(maxEntries),
		Stats: ArenaStats{
			Budget: maxEntries,
		},
	}, nil
}

func ValidateBudget(maxEntries int) error {
	return errors.Join(checkBudgetRange(maxEntries), checkBudgetPowerOfTwo(maxEntries))
}

func checkBudgetRange(maxEntries int) error {
	if maxEntries < MaxEntriesPerSketch {
		return &fielderr.Error{
			Field: FieldMaxEntries,
			Err:   fmt.Errorf("%d %w one full sketch of %d", maxEntries, fielderr.ErrBelow, MaxEntriesPerSketch),
		}
	}
	if maxEntries > maxBudgetEntries {
		return &fielderr.Error{
			Field: FieldMaxEntries,
			Err:   fmt.Errorf("%d %w %d", maxEntries, fielderr.ErrAbove, maxBudgetEntries),
		}
	}
	return nil
}

func checkBudgetPowerOfTwo(maxEntries int) error {
	if bits.OnesCount(uint(maxEntries)) == 1 {
		return nil
	}
	return &fielderr.Error{
		Field: FieldMaxEntries,
		Err:   fmt.Errorf("%d %w", maxEntries, ErrNotPowerOfTwo),
	}
}

func WorstCaseHeapBytes(maxEntries int) int64 {
	return int64(maxEntries)*wordBytes +
		bitmapBytes(maxEntries) +
		generationsBytes(maxEntries) +
		mappingBytes +
		overheadBytes
}

func WorstCheckpointBytes(maxEntries int) int64 {
	return arenaInCheckpoint.Of(WorstCaseHeapBytes(maxEntries))
}

func (a *Arena) Add(s *Sketch, nanos int64) {
	a.generations.check(s)
	if nanos <= 0 {
		a.addZero(s)
		return
	}
	a.addIndex(s, a.mapping.index(nanos))
}

func (a *Arena) addZero(s *Sketch) {
	if s.zero == maxZero {
		a.Stats.DroppedSamples++
		return
	}
	s.zero++
	s.Count++
	a.generations.touch(s)
}

func (a *Arena) Release(s *Sketch) {
	a.generations.check(s)
	a.releaseBlock(s)
	*s = Sketch{}
}

func (a *Arena) Equal(x, y *Sketch) bool {
	a.generations.check(x)
	a.generations.check(y)
	return x.Count == y.Count &&
		x.zero == y.zero &&
		slices.Equal(a.entries(x), a.entries(y))
}

func (a *Arena) entries(s *Sketch) []entry {
	if !s.hasBlock() {
		return nil
	}
	return a.blocks.block(s.offset, s.order)[:s.length]
}
