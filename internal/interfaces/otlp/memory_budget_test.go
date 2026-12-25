package otlp_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
)

type heapOf struct {
	All      int64
	Ingester int64
}

func TestConnectionsHeapBytes(t *testing.T) {
	want := heapOf{
		All:      21_299_200,
		Ingester: 152_043_520,
	}
	got := heapOf{
		All:      otlp.ConnectionsHeapBytes(4),
		Ingester: otlp.ConnectionsHeapBytes(64),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("heap of the grpc connections (-want +got):\n%s", diff)
	}
}

func TestWorstHeapIsTheInFlightBudget(t *testing.T) {
	const want = 10 * (4 << 20) * 11
	if got := otlp.WorstHeapBytes(); got != want {
		t.Errorf("WorstHeapBytes = %d, want %d", got, want)
	}
}
