package selfalert

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const ListedOwners = 16

type Sample struct {
	Now                time.Time
	Watermark          time.Time
	WatermarkKnown     bool
	Offered            uint64
	Reassigned         uint64
	LateDropped        uint64
	OwnersOverLimit    int
	Owners             []resource.ServiceRef
	SeriesLimitReached bool
	DroppedSamples     uint64
	TokensStale        bool
	TokensRegressed    bool
	RevokeBlocked      bool
	BucketDrift        bool
	EpochChanges       uint64
	MassRevokes        uint64
	WriteNotDenied     bool
	WriteProbeStale    bool
}

type Thresholds struct {
	WatermarkLag time.Duration
}

func (t Thresholds) Merge(other Thresholds) Thresholds {
	return Thresholds{
		WatermarkLag: max(t.WatermarkLag, other.WatermarkLag),
	}
}

func grown(current, previous uint64) uint64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (s *Sample) Observe(snapshot *topology.Snapshot) {
	stats := &snapshot.TrafficStats
	s.Watermark = snapshot.Watermark
	s.WatermarkKnown = snapshot.WatermarkKnown
	s.Offered = stats.Subjects.Offered
	s.Reassigned = stats.Subjects.Reassigned
	s.LateDropped = stats.Subjects.LateDropped
	s.OwnersOverLimit = stats.Cardinality.OwnersOverLimit
	s.Owners = stats.OwnersOverLimit[:min(len(stats.OwnersOverLimit), ListedOwners)]
	s.SeriesLimitReached = stats.SeriesLimitReached
	s.DroppedSamples = stats.Sketch.DroppedSamples
}
