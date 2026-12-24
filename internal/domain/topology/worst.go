package topology

import "github.com/DmytroLysenko1/faultline/pkg/checkpoint"

func CheckpointSections() []checkpoint.Tag {
	return []checkpoint.Tag{sectionLimits, sectionBuilder, sectionMatcher, sectionGraph, sectionTraffic}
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
		sectionTraffic: l.trafficLimits().WorstCheckpointBytes(),
	}
}
