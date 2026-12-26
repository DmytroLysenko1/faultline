package processing_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestTheLagThresholdAllowsTheDelayTheIdleGapAndOneFire(t *testing.T) {
	limits := topology.Limits{
		EarlyFirePeriod: 30 * time.Second,
	}
	limits.Windows.Delay = 31 * time.Second
	difftest.Assert(t, "longest watermark lag", 96*time.Second, processing.LongestWatermarkLag(&limits, 5*time.Second))
}
