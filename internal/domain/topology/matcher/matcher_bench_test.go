package matcher_test

import (
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
)

const benchPendingHalves = 100_000

func BenchmarkHeapPerPendingHalf(b *testing.B) {
	spans := lo.Times(benchPendingHalves, func(i int) span.Span {
		return telemetrytest.NumberedSpan(b, kind.Client, uint64(i), "frontend")
	})
	limits := matcher.Limits{
		TTL:           time.Minute,
		MaxPending:    benchPendingHalves,
		TombstoneTTL:  time.Minute,
		MaxTombstones: 1,
	}
	for b.Loop() {
		grown := heaptest.Growth(func() any {
			pairing := matcherOf(b, limits, ignoreLost)
			for _, observed := range spans {
				pairing.Match(&observed)
			}
			return pairing
		})
		b.ReportMetric(float64(grown)/benchPendingHalves, "B/half")
	}
}
