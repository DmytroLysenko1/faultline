package processing

import (
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
)

const lagSlack = 30 * time.Second

func Thresholds(limits *topology.Limits, idleAfter time.Duration) selfalert.Thresholds {
	return selfalert.Thresholds{
		WatermarkLag: limits.Windows.Delay + idleAfter + limits.EarlyFirePeriod + lagSlack,
	}
}
