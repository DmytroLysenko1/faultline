package topology

import (
	"unsafe"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/handle"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	participantBytes   = int64(unsafe.Sizeof(resource.ServiceRef{}))
	matchedCallBytes   = int64(unsafe.Sizeof(call.Call{}))
	servedBytes        = int64(unsafe.Sizeof(resource.ServiceRef{}))
	appliedBytes       = 2*int64(unsafe.Sizeof(handle.Node(0))) + int64(unsafe.Sizeof(handle.Edge(0)))
	servedIndexBytes   = int64(unsafe.Sizeof(0))
	rebuiltViewCopies  = 1
	nodeViewBytes      = int64(unsafe.Sizeof(NodeView{}))
	edgeViewBytes      = int64(unsafe.Sizeof(EdgeView{}))
	snapshotFixedBytes = 64 << 10
)

func GraphHeapFields() []fielderr.Name {
	return []fielderr.Name{
		traffic.FieldMaxNodes,
		traffic.FieldMaxEdges,
	}
}

func HeapFields() (lower, raise []fielderr.Name) {
	lower = append(GraphHeapFields(),
		matcher.FieldMaxPending,
		tombstone.FieldMaxTombstones,
		traffic.FieldMaxSeries,
		sketch.FieldMaxEntries,
		stream.FieldDelay,
		stream.FieldAllowedLateness,
		stream.FieldSlackWindows,
	)
	return lower, []fielderr.Name{stream.FieldSize}
}

func (l *Limits) WorstCaseHeapBytes() int64 {
	graphLimits := l.graphLimits()
	rebuilt := rebuiltViewCopies * graphLimits.ViewHeapBytes()
	return l.matcherLimits().WorstCaseHeapBytes() + graphLimits.WorstCaseHeapBytes() + rebuilt +
		l.TrafficLimits().WorstCaseHeapBytes()
}

func (l *Limits) ViewHeapBytes() int64 {
	return int64(l.MaxNodes)*nodeViewBytes + int64(l.MaxEdges)*edgeViewBytes + snapshotFixedBytes
}

func (l *Limits) CheckpointIndexBytes() int64 {
	return l.graphLimits().CheckpointIndexBytes()
}

func ApplyHeapBytes(maxSpans int) int64 {
	return int64(maxSpans) * (participantBytes + matchedCallBytes + servedBytes + appliedBytes + servedIndexBytes)
}

func (l *Limits) WorstCheckpointBytes() int64 {
	var worst int64
	for _, bytes := range l.worstSectionBytes() {
		worst += bytes
	}
	return worst
}

func (l *Limits) worstSectionBytes() map[checkpoint.Tag]int64 {
	return map[checkpoint.Tag]int64{
		sectionMatcher: l.matcherLimits().WorstCheckpointBytes(),
		sectionGraph:   l.graphLimits().WorstCheckpointBytes(),
		sectionTraffic: l.TrafficLimits().WorstCheckpointBytes(),
	}
}
