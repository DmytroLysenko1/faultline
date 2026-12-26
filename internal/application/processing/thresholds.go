package processing

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const lagSlack = 30 * time.Second

func LongestWatermarkLag(limits *topology.Limits, idleAfter time.Duration) time.Duration {
	return limits.Windows.Delay + idleAfter + limits.EarlyFirePeriod + lagSlack
}
