package graph

import (
	"unsafe"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

const (
	edgeHeapBytes   = 264
	nodeHeapBytes   = 240
	nodeStringBytes = 2048
	evidenceCopies  = 3
	evidenceBytes   = evidenceCopies * int64(unsafe.Sizeof(Evidence{}))
	graphFixedBytes = 64 << 10
	pageBytes       = 8 << 10
	slicesPerCopy   = 2
	roundingBytes   = slicesPerCopy * pageBytes
	viewNodeBytes   = int64(unsafe.Sizeof(Node{}))
	viewEdgeBytes   = int64(unsafe.Sizeof(Edge{}))
	indexNodeBytes  = int64(unsafe.Sizeof((*Node)(nil)))
	indexEdgeBytes  = int64(unsafe.Sizeof((*Edge)(nil)))

	nodesAndEdgesInCheckpoint checkpoint.PermilleOfHeap = 220
)

func (l Limits) WorstCaseHeapBytes() int64 {
	return l.nodesAndEdgesHeapBytes() + l.pointersHeapBytes()
}

func (l Limits) nodesAndEdgesHeapBytes() int64 {
	return int64(l.MaxEdges)*edgeHeapBytes + int64(l.MaxNodes)*(nodeHeapBytes+nodeStringBytes+evidenceBytes) + graphFixedBytes
}

func (l Limits) WorstCheckpointBytes() int64 {
	return nodesAndEdgesInCheckpoint.Of(l.nodesAndEdgesHeapBytes() + l.ViewBytes())
}

func (l Limits) ViewBytes() int64 {
	return int64(l.MaxNodes)*viewNodeBytes + int64(l.MaxEdges)*viewEdgeBytes
}

func (l Limits) ViewHeapBytes() int64 {
	return l.ViewBytes() + roundingBytes
}

func (l Limits) CheckpointIndexBytes() int64 {
	return l.pointersHeapBytes()
}

func (l Limits) pointersHeapBytes() int64 {
	return int64(l.MaxNodes)*indexNodeBytes + int64(l.MaxEdges)*indexEdgeBytes + roundingBytes
}
