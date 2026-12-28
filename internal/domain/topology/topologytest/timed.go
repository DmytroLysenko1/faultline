package topologytest

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
)

const TimedLatency = 5 * time.Millisecond

func OperationOf(trace uint64) string {
	names := [...]string{"GET /cart", "POST /cart", "GET /checkout"}
	return names[trace%uint64(len(names))]
}

func Lasting(latency time.Duration, end time.Time) eventtime.Interval {
	return eventtime.FromUnixNanos(uint64(end.Add(-latency).UnixNano()), uint64(end.UnixNano()))
}

func TimedHalf(tb testing.TB, spanKind kind.Kind, trace uint64, service string, end time.Time, failed bool) span.Span {
	tb.Helper()
	half := telemetrytest.NumberedSpan(tb, spanKind, trace, service)
	half.Interval = Lasting(TimedLatency, end)
	half.Operation = operation.Operation{
		Protocol: operation.ProtocolHTTP,
		Name:     OperationOf(trace),
	}
	half.Failed = failed
	return half
}

func TimedPair(tb testing.TB, trace uint64, caller, callee string, end time.Time, failed bool) []span.Span {
	tb.Helper()
	return []span.Span{
		TimedHalf(tb, kind.Client, trace, caller, end, false),
		TimedHalf(tb, kind.Server, trace, callee, end, failed),
	}
}
