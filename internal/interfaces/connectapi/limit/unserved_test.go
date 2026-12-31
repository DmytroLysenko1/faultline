package limit_test

import (
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const askedProcedure = "/asked"

var errFull = errors.New("no room")

func refuse(t *testing.T, unserved *limit.Unserved, reasons ...limit.Reason) {
	t.Helper()
	for _, reason := range reasons {
		err := unserved.Refuse(t.Context(), reason, askedProcedure, errFull)
		if !errors.Is(err, errFull) || connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("Refuse(%s) = %v, want resource_exhausted around %v", reason, err, errFull)
		}
	}
}

func busyLine(reason string, suppressed float64) map[string]any {
	return map[string]any{
		"level":               logtest.LevelWarn,
		"reason":              reason,
		"procedure":           askedProcedure,
		"suppressed_requests": suppressed,
	}
}

func timedUnserved(t *testing.T) (*limit.Unserved, *clocktest.Manual, *logtest.Buffer) {
	t.Helper()
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	unserved, err := limit.NewUnserved(clock, logtest.Logger(logs))
	if err != nil {
		t.Fatalf("NewUnserved: %v", err)
	}
	return unserved, clock, logs
}

func TestEachReasonIsCountedAndLoggedOncePerInterval(t *testing.T) {
	unserved, clock, logs := timedUnserved(t)
	refuse(t, unserved, limit.ReasonSlots, limit.ReasonSlots, limit.ReasonSlots, limit.ReasonResponseBudget)
	clock.Advance(10*time.Second - time.Nanosecond)
	refuse(t, unserved, limit.ReasonSlots)
	clock.Advance(time.Nanosecond)
	refuse(t, unserved, limit.ReasonSlots)
	want := []map[string]any{
		busyLine("slots", 0),
		busyLine("response_budget", 0),
		busyLine("slots", 3),
	}
	got := logtest.Picked(logs.All(t, "api.busy"), "level", "reason", "procedure", "suppressed_requests")
	difftest.Assert(t, "busy lines", want, got)
	difftest.Assert(t, "unserved", limit.Stats{
		Refused: [limit.ReasonCount]uint64{
			limit.ReasonSlots:          5,
			limit.ReasonResponseBudget: 1,
		},
	}, unserved.Stats())
}

func overdueLine(stage string, suppressed float64) map[string]any {
	return map[string]any{
		"level":               logtest.LevelWarn,
		"stage":               stage,
		"procedure":           askedProcedure,
		"suppressed_requests": suppressed,
	}
}

func TestEachStageIsCountedAndLoggedOncePerInterval(t *testing.T) {
	unserved, clock, logs := timedUnserved(t)
	stages := []limit.Stage{limit.StageBody, limit.StageGraph, limit.StageAnswer, limit.StageBody, limit.StageBody}
	for _, stage := range stages {
		unserved.DeadlineExceeded(t.Context(), stage, askedProcedure)
	}
	clock.Advance(10*time.Second - time.Nanosecond)
	unserved.DeadlineExceeded(t.Context(), limit.StageBody, askedProcedure)
	clock.Advance(time.Nanosecond)
	unserved.DeadlineExceeded(t.Context(), limit.StageBody, askedProcedure)
	want := []map[string]any{
		overdueLine("body", 0),
		overdueLine("graph", 0),
		overdueLine("answer", 0),
		overdueLine("body", 3),
	}
	got := logtest.Picked(logs.All(t, "api.deadline_exceeded"), "level", "stage", "procedure", "suppressed_requests")
	difftest.Assert(t, "deadline lines", want, got)
	difftest.Assert(t, "missed deadlines", limit.Stats{
		DeadlineExceeded: [limit.StageCount]uint64{
			limit.StageBody:   5,
			limit.StageGraph:  1,
			limit.StageAnswer: 1,
		},
	}, unserved.Stats())
}

func TestAnUnwrittenRefusalIsLoggedOncePerInterval(t *testing.T) {
	unserved, clock, logs := timedUnserved(t)
	for range 3 {
		unserved.RefusalNotWritten(t.Context(), askedProcedure, errBrokenConnection)
	}
	clock.Advance(limit.LogInterval)
	unserved.RefusalNotWritten(t.Context(), askedProcedure, errBrokenConnection)
	got := logtest.Values(logs.All(t, "api.reject_write_failed"), "suppressed_requests")
	difftest.Assert(t, "suppressed lines", []any{float64(0), float64(2)}, got)
}

func TestUnservedNeedsAClockAndALogger(t *testing.T) {
	_, withoutClock := limit.NewUnserved(nil, silentLogger())
	_, withoutLogger := limit.NewUnserved(clocktest.Fixed{}, nil)
	for _, err := range []error{withoutClock, withoutLogger} {
		if !errors.Is(err, limit.ErrDependencyMissing) {
			t.Errorf("NewUnserved = %v, want %v", err, limit.ErrDependencyMissing)
		}
	}
}
