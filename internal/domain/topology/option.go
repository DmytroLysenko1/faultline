package topology

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

type windowSink interface {
	Open(from, to time.Time, nodesFull bool, silent traffic.Pause)
	Row(row *traffic.Row)
	Close()
}

type incompleteSink interface {
	Incomplete(service resource.ServiceRef, late traffic.Lateness)
}

type Option func(*Builder)

func WithWindowSink(sink windowSink) Option {
	return func(b *Builder) {
		b.windows = sink
	}
}

func WithIncompleteSink(sink incompleteSink) Option {
	return func(b *Builder) {
		b.incomplete = sink
	}
}
