package topology

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type (
	Continuity = traffic.Continuity
	Pause      = traffic.Pause
)

const (
	ShortestPause = traffic.ShortestPause
	MostPauses    = traffic.MostPauses
)

func (b *Builder) Follow(received *batch.Batch, adjacent bool) {
	b.Traffic.Continuity.Follow(received, adjacent)
}

func (b *Builder) Continuity() Continuity {
	return b.Traffic.Continuity.Clone()
}

func (b *Builder) resume(kept Continuity, saved *Limits) error {
	if err := b.Traffic.Resume(kept, b.Graph.Observed.Arrivals.Now()); err != nil {
		return err
	}
	if saved.MaxNodes < b.limits.MaxNodes && b.Graph.RefusedNodesAt(saved.MaxNodes) {
		b.Traffic.Continuity = Continuity{}
	}
	return nil
}
