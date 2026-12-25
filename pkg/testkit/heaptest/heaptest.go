package heaptest

import (
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/atomicmax"
)

const (
	liveBytesMetric         = "/gc/heap/live:bytes"
	stoppedWorld            = "gcstoptheworld=1"
	workAndSampler          = 2
	readingsInFlightAtStart = 1
)

func MarkedLive() int64 {
	runtime.GC()
	sample := []metrics.Sample{
		{
			Name: liveBytesMetric,
		},
	}
	metrics.Read(sample)
	return int64(min(sample[0].Value.Uint64(), math.MaxInt64))
}

type PeakSampler struct {
	tb       testing.TB
	peak     atomic.Int64
	taken    atomic.Int64
	atStart  int64
	stop     chan struct{}
	halted   sync.Once
	sampling sync.WaitGroup
}

func startSampler(tb testing.TB) *PeakSampler {
	tb.Helper()
	reserveProcessor(tb)
	sampler := &PeakSampler{
		tb:   tb,
		stop: make(chan struct{}),
	}
	tb.Cleanup(sampler.halt)
	sampler.sampling.Go(sampler.sample)
	sampler.atStart = sampler.taken.Load()
	return sampler
}

func StartPeakSampler(tb testing.TB) *PeakSampler {
	tb.Helper()
	requireStoppedWorld(tb)
	return startSampler(tb)
}

func requireStoppedWorld(tb testing.TB) {
	tb.Helper()
	if !slices.Contains(strings.Split(os.Getenv("GODEBUG"), ","), stoppedWorld) {
		tb.Skipf("a concurrent collection counts new garbage as live: run with GODEBUG=%s, like make test-probes", stoppedWorld)
	}
}

func reserveProcessor(tb testing.TB) {
	tb.Helper()
	configured := runtime.GOMAXPROCS(0)
	runtime.GOMAXPROCS(max(configured, workAndSampler))
	tb.Cleanup(func() {
		runtime.GOMAXPROCS(configured)
	})
}

func (s *PeakSampler) sample() {
	for {
		s.record()
		select {
		case <-s.stop:
			return
		default:
		}
	}
}

func (s *PeakSampler) record() {
	atomicmax.Raise(&s.peak, MarkedLive())
	s.taken.Add(1)
}

func (s *PeakSampler) readDuringTheWork() bool {
	return s.taken.Load()-s.atStart > readingsInFlightAtStart
}

func (s *PeakSampler) halt() {
	s.halted.Do(func() {
		close(s.stop)
	})
	s.sampling.Wait()
}

func (s *PeakSampler) Stop() int64 {
	s.tb.Helper()
	if !s.readDuringTheWork() {
		s.tb.Error("no heap reading began and ended while the measured work ran: its peak is unknown")
	}
	s.halt()
	s.record()
	return s.peak.Load()
}

func SettledLive() int64 {
	runtime.GC()
	return MarkedLive()
}

func Allocated() int64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.TotalAlloc, math.MaxInt64))
}

func InUse() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.HeapAlloc, math.MaxInt64))
}

func Growth(build func() any) uint64 {
	before := InUse()
	built := build()
	grown := InUse() - before
	runtime.KeepAlive(built)
	runtime.KeepAlive(build)
	return uint64(max(grown, 0))
}
