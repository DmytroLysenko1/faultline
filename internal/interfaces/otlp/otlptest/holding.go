package otlptest

import (
	"context"
	"iter"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
)

const (
	ShortRouteBytes = 16
	arrivalDeadline = time.Minute
)

type HeapShape struct {
	Name   string
	Traces func(testing.TB) ptrace.Traces
}

func HeapShapes() []HeapShape {
	return []HeapShape{
		{
			Name:   "the most spans without attributes",
			Traces: MinimalSpans,
		},
		{
			Name: "short unique routes",
			Traces: func(tb testing.TB) ptrace.Traces {
				return RoutedSpans(tb, ShortRouteBytes)
			},
		},
		{
			Name: "the longest unique routes",
			Traces: func(tb testing.TB) ptrace.Traces {
				return RoutedSpans(tb, operation.MaxNameBytes)
			},
		},
	}
}

type Holding struct {
	Arrived chan struct{}
	Release chan struct{}
	accept  *ingest.AcceptBatch
}

func NewHolding(requests int) Holding {
	return Holding{
		Arrived: make(chan struct{}, requests),
		Release: make(chan struct{}),
		accept:  ingest.NewAcceptBatch(DiscardJournal{}, operation.NewNormalizer(nil)),
	}
}

func (h Holding) Execute(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error) {
	held := ingest.AcceptCommand{
		SpanCount: command.SpanCount,
		Records:   h.records(command),
	}
	return h.accept.Execute(ctx, held)
}

func (h Holding) records(command ingest.AcceptCommand) iter.Seq2[resource.Resource, *ingest.Record] {
	return func(yield func(resource.Resource, *ingest.Record) bool) {
		for source, fields := range command.Records {
			if !yield(source, fields) {
				return
			}
		}
		h.Arrived <- struct{}{}
		<-h.Release
	}
}

func (h Holding) WaitArrivals(tb testing.TB, requests int, failed <-chan struct{}) {
	tb.Helper()
	deadline := time.After(arrivalDeadline)
	for range requests {
		select {
		case <-h.Arrived:
		case <-failed:
			tb.Fatalf("a held request failed before reaching its last span")
		case <-deadline:
			tb.Fatalf("held requests did not reach their last span within %v", arrivalDeadline)
		}
	}
}
