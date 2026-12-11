package rolestack

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const testBudget = time.Second

var (
	ErrA = errors.New("a failed")
	ErrB = errors.New("b failed")
	ErrC = errors.New("c failed")
	ErrX = errors.New("x failed")
	ErrZ = errors.New("z failed")
)

var (
	ErrLeaseGone  = fmt.Errorf("renew: %w", ownership.ErrLeaseLost)
	ErrStakeLease = &StageError{
		Stage: "p0/stake",
		Err:   fmt.Errorf("stake: %w", ownership.ErrLeaseLost),
	}
)

func FinalReports(t *testing.T, logs *logtest.Buffer) []map[string]any {
	t.Helper()
	var finals []map[string]any
	for _, record := range logs.All(t, EventPipelineStats) {
		if record["final"] == true {
			finals = append(finals, record)
		}
	}
	return finals
}

const (
	StageStarting     = stageStarting
	StageServing      = stageServing
	StageStopping     = stageStopping
	LayerStats        = layerStats
	ExitGrace         = exitGrace
	StatsInterval     = statsInterval
	ComponentStats    = componentStats
	FinalReportBudget = finalReportBudget
)

var (
	ErrStopAbandoned         = errStopAbandoned
	ErrUndeclaredComponent   = errUndeclaredComponent
	ErrDuplicateComponent    = errDuplicateComponent
	ErrComponentOutlivedStop = errComponentOutlivedStop
)

const (
	StressRuns       = stressRuns
	LateLineInterval = lateLineInterval
	TickSlack        = tickSlack
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}
