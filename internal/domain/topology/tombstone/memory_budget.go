package tombstone

import "github.com/DmytroLysenko1/faultline/pkg/checkpoint"

const (
	entryHeapBytes      = 104
	ringGrowthSlotBytes = 16

	entriesInCheckpoint checkpoint.PermilleOfHeap = 292
)

func WorstCaseHeapBytes(limit int) int64 {
	return int64(limit) * (entryHeapBytes + ringGrowthSlotBytes)
}

func WorstCheckpointBytes(limit int) int64 {
	return entriesInCheckpoint.Of(WorstCaseHeapBytes(limit))
}
