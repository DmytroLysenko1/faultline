package topology

import (
	"slices"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type (
	Continuity = traffic.Continuity
	Pause      = traffic.Pause
)

func (b *Builder) RestartAt(receivedAt time.Time) time.Time {
	return b.Traffic.RestartAt(receivedAt)
}

func (b *Builder) HeardAt(receivedAt time.Time) {
	b.Traffic.HeardAt(receivedAt)
}

func (b *Builder) Continue(from Continuity) {
	if b.nodesRaised {
		from = Continuity{}
	}
	b.Traffic.Continue(from)
}

func (b *Builder) Continuous() bool {
	return b.Traffic.Continuity.Known()
}

func (b *Builder) Continuity() Continuity {
	kept := b.Traffic.Continuity
	kept.Pauses = slices.Clone(kept.Pauses)
	return kept
}
