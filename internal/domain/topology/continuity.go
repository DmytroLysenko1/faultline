package topology

import (
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type (
	Continuity = traffic.Continuity
	Pause      = traffic.Pause
)

const ShortestPause = traffic.ShortestPause

func (b *Builder) Follow(received *batch.Batch, adjacent bool) {
	b.Traffic.Continuity.Follow(received, adjacent)
}

func (b *Builder) Continuity() Continuity {
	return b.Traffic.Continuity.Clone()
}

func (b *Builder) Continue(from Continuity) {
	if b.nodesRaised {
		from = Continuity{}
	}
	b.Traffic.Continue(from)
}
