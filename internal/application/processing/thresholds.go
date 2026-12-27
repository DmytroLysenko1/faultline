package processing

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const (
	lagSlack   = 30 * time.Second
	staleAfter = time.Minute
)

func LongestWatermarkLag(limits *topology.Limits, idleAfter time.Duration) time.Duration {
	return limits.Windows.Delay + idleAfter + limits.EarlyFirePeriod + lagSlack
}

func LongestUnsecured(interval, step, cycle time.Duration) time.Duration {
	if interval <= 0 {
		return staleAfter
	}
	attempt := interval + step
	refusals := int64((cycle + interval - 1) / interval)
	return max(staleAfter, min(time.Duration(refusals)*attempt, cycle+attempt)+cycle)
}
