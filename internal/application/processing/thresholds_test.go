package processing_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestTheLagThresholdAllowsTheDelayTheIdleGapAndOneFire(t *testing.T) {
	limits := topology.Limits{
		EarlyFirePeriod: 30 * time.Second,
	}
	limits.Windows.Delay = 31 * time.Second
	want := selfalert.Thresholds{
		WatermarkLag: 96 * time.Second,
	}
	difftest.Assert(t, "thresholds", want, processing.Thresholds(&limits, 5*time.Second))
}
