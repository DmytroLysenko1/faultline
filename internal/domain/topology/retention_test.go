//go:build !race

package topology_test

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	retainedPairs    = 2_000
	retainedNameSize = 256
	retainedPause    = 10 * time.Millisecond
)

func TestApplyDoesNotKeepAReleasedBatchAlive(t *testing.T) {
	builder := newTestBuilder(t, builderLimits())
	start := telemetrytest.Epoch()
	var freed atomic.Int64
	spans := make([]span.Span, 0, 2*retainedPairs)
	for trace := range uint64(retainedPairs) {
		name := fmt.Sprintf("%0*d", retainedNameSize, trace)
		runtime.AddCleanup(unsafe.StringData(name), func(*atomic.Int64) { freed.Add(1) }, &freed)
		pair := topologytest.TimedPair(t, trace+1, "frontend", "cart", start.Add(time.Second), false)
		for i := range pair {
			pair[i].Operation = operation.Operation{Protocol: operation.ProtocolHTTP, Name: name}
		}
		spans = append(spans, pair...)
	}
	builder.Apply(new(receivedAt(t, start.Add(time.Second), spans...)))
	builder.Apply(new(receivedAt(t, start.Add(2*time.Second), topologytest.TimedPair(t, 0, "frontend", "cart", start, false)...)))
	builder.Apply(new(batch.Heartbeat(batch.AtOnce(start.Add(redFlushAhead)))))
	waittest.EventuallyEvery(t, "every operation name freed", waittest.Within, retainedPause, func() bool {
		runtime.GC()
		return freed.Load() == retainedPairs
	})
	runtime.KeepAlive(builder)
}
