package tombstone_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/ids"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint/checkpointtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const benchTombstones = 1_000_000

func filledSet(b *testing.B) *tombstone.Set {
	b.Helper()
	stones := newSet(b, benchTombstones)
	for i := range uint64(benchTombstones) {
		stones.Add(ids.NewCallKey(telemetrytest.NumberedTrace(i), ids.SpanID{1}), tombstone.BothSides, time.Minute)
	}
	return &stones
}

func BenchmarkHeapPerTombstone(b *testing.B) {
	for b.Loop() {
		grown := heaptest.Growth(func() any {
			return filledSet(b)
		})
		b.ReportMetric(float64(grown)/benchTombstones, "B/tombstone")
	}
}

func BenchmarkRestore(b *testing.B) {
	data := checkpointtest.Section(b, 1, tombstoneSection, filledSet(b).WriteCheckpoint)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := restoreSet(benchTombstones, data); err != nil {
			b.Fatalf("restore: %v", err)
		}
	}
}
