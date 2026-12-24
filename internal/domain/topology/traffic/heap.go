package traffic

import (
	"unsafe"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	subjectREDBytes = int64(unsafe.Sizeof(SubjectRED{}))
	nodeBookBytes   = int64(unsafe.Sizeof(resource.ServiceRef{}))
	edgeBookBytes   = int64(unsafe.Sizeof(edgeEnds{}))

	windowsAndBookInCheckpoint checkpoint.PermilleOfHeap = 360
)

func (l *Limits) WorstCaseHeapBytes() int64 {
	return l.windowsAndBookHeapBytes() + sketch.WorstCaseHeapBytes(l.SketchEntries)
}

func (l *Limits) WorstCheckpointBytes() int64 {
	return windowsAndBookInCheckpoint.Of(l.windowsAndBookHeapBytes()) + sketch.WorstCheckpointBytes(l.SketchEntries)
}

func (l *Limits) windowsAndBookHeapBytes() int64 {
	engines := stream.WorstCaseHeapBytes[subjectKey, red.Cell](l.Windows, l.subjectOptions().Capacity) +
		stream.WorstCaseHeapBytes[operationKey, red.Counts](l.Windows, l.operationOptions().Capacity) +
		stream.WorstCaseHeapBytes[subjectKey, red.Counts](l.Windows, l.overflowOptions().Capacity)
	book := int64(l.MaxNodes)*nodeBookBytes + int64(l.MaxEdges)*edgeBookBytes
	return engines + cardinality.WorstHeapBytes(l.MaxSeries, l.MaxNodes) + book + l.ViewHeapBytes()
}

func (l *Limits) ViewHeapBytes() int64 {
	return int64(l.subjects()) * subjectREDBytes
}
