package processingtest

import (
	"context"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const (
	testFirePeriod   = time.Second
	testMaxHeldBytes = 64 << 20
)

type Feed interface {
	Receive(ctx context.Context, limit int, maxWait time.Duration) ([]processing.Delivery, error)
}

type Publisher interface {
	Publish(ctx context.Context, snapshot *topology.Snapshot) error
}

type Clock interface {
	Now() time.Time
}

func Cadence() processing.Cadence {
	return processing.Cadence{
		FirePeriod:   testFirePeriod,
		MaxHeldBytes: testMaxHeldBytes,
	}
}

func NewPipeline(tb testing.TB, feed Feed, builder *topology.Builder, publisher Publisher, clock Clock) *processing.Pipeline {
	tb.Helper()
	pipeline, err := processing.NewPipeline(feed, builder, publisher, nil, clock, Cadence())
	if err != nil {
		tb.Fatalf("NewPipeline: %v", err)
	}
	return pipeline
}
