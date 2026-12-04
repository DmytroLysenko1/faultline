package main

import (
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const maxListedOwners = 16

func fillSample(snapshot *topology.Snapshot, sample *selfalert.Sample) {
	stats := &snapshot.TrafficStats
	sample.Watermark = snapshot.Watermark
	sample.WatermarkKnown = snapshot.WatermarkKnown
	sample.Offered = stats.Subjects.Offered
	sample.Reassigned = stats.Subjects.Reassigned
	sample.LateDropped = stats.Subjects.LateDropped
	sample.OwnersOverLimit = stats.Cardinality.OwnersOverLimit
	sample.Owners = stats.OwnersOverLimit[:min(len(stats.OwnersOverLimit), maxListedOwners)]
	sample.SeriesLimitReached = stats.SeriesLimitReached
	sample.DroppedSamples = stats.Sketch.DroppedSamples
}
