package heaptest

import (
	"math"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/atomicmax"
)

const liveBytesMetric = "/gc/heap/live:bytes"

func InUse() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.HeapAlloc, math.MaxInt64))
}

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

func Allocated() int64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.TotalAlloc, math.MaxInt64))
}

type PeakSampler struct {
	peak     atomic.Int64
	stop     chan struct{}
	halted   sync.Once
	sampling sync.WaitGroup
}

func StartPeakSampler(tb testing.TB) *PeakSampler {
	tb.Helper()
	sampler := &PeakSampler{
		stop: make(chan struct{}),
	}
	sampler.sampling.Go(sampler.sample)
	tb.Cleanup(sampler.halt)
	return sampler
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
}

func (s *PeakSampler) halt() {
	s.halted.Do(func() {
		close(s.stop)
	})
	s.sampling.Wait()
}

func (s *PeakSampler) Stop() int64 {
	s.halt()
	s.record()
	return s.peak.Load()
}

func SettledLive() int64 {
	runtime.GC()
	return MarkedLive()
}
