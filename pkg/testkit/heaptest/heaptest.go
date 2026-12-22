package heaptest

import (
	"math"
	"runtime"
)

func InUse() int64 {
	runtime.GC()
	return InUseWithPools()
}

func InUseWithPools() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.HeapAlloc, math.MaxInt64))
}

func Allocated() int64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(min(stats.TotalAlloc, math.MaxInt64))
}
