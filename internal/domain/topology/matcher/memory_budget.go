package matcher

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	pendingHalfHeapBytes  = 288
	serviceRefStringBytes = 512
	operationNameBytes    = operation.MaxNameBytes

	statsAndClockImageBytes = 80

	halvesInCheckpoint checkpoint.PermilleOfHeap = 784
)

func (l Limits) WorstCaseHeapBytes() int64 {
	return l.pendingHeapBytes() + tombstone.WorstCaseHeapBytes(l.MaxTombstones)
}

func (l Limits) WorstCheckpointBytes() int64 {
	waitingHalves := halvesInCheckpoint.Of(l.pendingHeapBytes())
	return statsAndClockImageBytes + waitingHalves + tombstone.WorstCheckpointBytes(l.MaxTombstones)
}

func (l Limits) pendingHeapBytes() int64 {
	return int64(l.MaxPending) * (pendingHalfHeapBytes + serviceRefStringBytes + operationNameBytes)
}
