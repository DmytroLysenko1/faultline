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

func refuse(t *testing.T, refusals *limit.Refusals, reasons ...limit.Reason) {
	t.Helper()
	for _, reason := range reasons {
		err := refusals.Refuse(t.Context(), reason, askedProcedure, errFull)
		if !errors.Is(err, errFull) || connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Errorf("Refuse(%s) = %v, want resource_exhausted around %v", reason, err, errFull)
		}
	}
}

func busyLine(reason string, suppressed float64) map[string]any {
	return map[string]any{
		"level":               "WARN",
		"reason":              reason,
		"procedure":           askedProcedure,
		"suppressed_requests": suppressed,
	}
}

func timedRefusals(t *testing.T) (*limit.Refusals, *clocktest.Manual, *logtest.Buffer) {
	t.Helper()
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	refusals, err := limit.NewRefusals(clock, logtest.Logger(logs))
	if err != nil {
		t.Fatalf("NewRefusals: %v", err)
	}
	return refusals, clock, logs
}

func TestEachReasonIsCountedAndLoggedOnceInTenSeconds(t *testing.T) {
	refusals, clock, logs := timedRefusals(t)
	refuse(t, refusals, limit.ReasonSlots, limit.ReasonSlots, limit.ReasonSlots, limit.ReasonResponseBudget)
	clock.Advance(10*time.Second - time.Nanosecond)
	refuse(t, refusals, limit.ReasonSlots)
	clock.Advance(time.Nanosecond)
	refuse(t, refusals, limit.ReasonSlots)
	want := []map[string]any{
		busyLine("slots", 0),
		busyLine("response_budget", 0),
		busyLine("slots", 3),
	}
	got := logtest.Picked(logs.All(t, "api.busy"), "level", "reason", "procedure", "suppressed_requests")
	difftest.Assert(t, "busy lines", want, got)
	difftest.Assert(t, "refusals", limit.Stats{
		Refused: [limit.ReasonCount]uint64{
			limit.ReasonSlots:          5,
			limit.ReasonResponseBudget: 1,
		},
	}, refusals.Stats())
}

func TestAnUnwrittenRefusalIsLoggedOnceInTenSeconds(t *testing.T) {
	refusals, clock, logs := timedRefusals(t)
	for range 3 {
		refusals.WriteFailed(t.Context(), askedProcedure, errBrokenConnection)
	}
	clock.Advance(10 * time.Second)
	refusals.WriteFailed(t.Context(), askedProcedure, errBrokenConnection)
	got := logtest.Values(logs.All(t, "api.reject_write_failed"), "suppressed_requests")
	difftest.Assert(t, "suppressed lines", []any{float64(0), float64(2)}, got)
}

func TestRefusalsNeedAClockAndALogger(t *testing.T) {
	_, withoutClock := limit.NewRefusals(nil, silentLogger())
	_, withoutLogger := limit.NewRefusals(clocktest.Fixed{}, nil)
	for _, err := range []error{withoutClock, withoutLogger} {
		if !errors.Is(err, limit.ErrDependencyMissing) {
			t.Errorf("NewRefusals = %v, want %v", err, limit.ErrDependencyMissing)
		}
	}
}
