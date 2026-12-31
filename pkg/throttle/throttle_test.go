package throttle_test

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/throttle"
)

const (
	interval          = 10 * time.Second
	halfInterval      = interval / 2
	concurrentCallers = 8
	callsPerCaller    = 500
)

type admission struct {
	Suppressed throttle.Suppressed
	Admitted   bool
}

func admit(gate *throttle.Throttle, weight int64) admission {
	suppressed, admitted := gate.AdmitWeight(weight)
	return admission{
		Suppressed: suppressed,
		Admitted:   admitted,
	}
}

func TestFirstEventIsWrittenImmediately(t *testing.T) {
	gate := throttle.New(interval, clocktest.NewManual(time.Unix(0, 0)))
	want := admission{
		Admitted: true,
	}
	if diff := cmp.Diff(want, admit(gate, 3)); diff != "" {
		t.Errorf("first admission (-want +got):\n%s", diff)
	}
}

func TestEventsWithinTheIntervalAreSuppressedAndReportedOnce(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	admit(gate, 1)
	clock.Advance(halfInterval)
	got := []admission{
		admit(gate, 2),
		admit(gate, 5),
	}
	clock.Advance(halfInterval)
	got = append(got, admit(gate, 7), admit(gate, 11))
	want := []admission{
		{},
		{},
		{
			Suppressed: throttle.Suppressed{
				Events: 2,
				Weight: 7,
			},
			Admitted: true,
		},
		{},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("admissions (-want +got):\n%s", diff)
	}
}

func TestWrittenEventIsNotCountedAsSuppressed(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	admit(gate, 1)
	clock.Advance(interval)
	admit(gate, 4)
	clock.Advance(interval)
	if diff := cmp.Diff(throttle.Suppressed{}, admit(gate, 9).Suppressed); diff != "" {
		t.Errorf("nothing was suppressed between two written events (-want +got):\n%s", diff)
	}
}

func TestConcurrentAdmitsLoseNoEvent(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	var admitted atomic.Int64
	var callers sync.WaitGroup
	for range concurrentCallers {
		callers.Go(func() {
			for range callsPerCaller {
				if _, ok := gate.Admit(); ok {
					admitted.Add(1)
				}
			}
		})
	}
	callers.Wait()
	clock.Advance(interval)
	final := admit(gate, 1)
	total := admitted.Load() + final.Suppressed.Events
	if want := int64(concurrentCallers * callsPerCaller); total != want {
		t.Errorf("written %d + suppressed %d = %d events, want %d", admitted.Load(), final.Suppressed.Events, total, want)
	}
}

func TestSuppressedCountRestartsAfterEachWrittenRecord(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	admit(gate, 1)
	admit(gate, 2)
	clock.Advance(interval)
	admit(gate, 3)
	clock.Advance(interval)
	want := admission{
		Admitted: true,
	}
	if diff := cmp.Diff(want, admit(gate, 4)); diff != "" {
		t.Errorf("record after a quiet interval reports old suppressions (-want +got):\n%s", diff)
	}
}

func TestADrainReportsTheSuppressedOnceAndKeepsTheInterval(t *testing.T) {
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	admit(gate, 1)
	admit(gate, 2)
	admit(gate, 5)
	drained := []throttle.Suppressed{
		gate.Drain(),
		gate.Drain(),
	}
	clock.Advance(halfInterval)
	got := []admission{
		admit(gate, 7),
	}
	clock.Advance(halfInterval)
	got = append(got, admit(gate, 11))
	wantDrained := []throttle.Suppressed{
		{
			Events: 2,
			Weight: 7,
		},
		{},
	}
	if diff := cmp.Diff(wantDrained, drained); diff != "" {
		t.Errorf("two drains in a row (-want +got):\n%s", diff)
	}
	want := []admission{
		{},
		{
			Suppressed: throttle.Suppressed{
				Events: 1,
				Weight: 7,
			},
			Admitted: true,
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("admissions after a drain (-want +got):\n%s", diff)
	}
}

func TestALineIsBuiltOnlyWhenItIsWritten(t *testing.T) {
	logs := &logtest.Buffer{}
	logger := logtest.Logger(logs)
	clock := clocktest.NewManual(time.Unix(0, 0))
	gate := throttle.New(interval, clock)
	var built []throttle.Suppressed
	for _, wait := range []time.Duration{0, 0, 0, interval} {
		clock.Advance(wait)
		gate.Log(t.Context(), logger, slog.LevelWarn, "gate.closed", func(suppressed throttle.Suppressed) []slog.Attr {
			built = append(built, suppressed)
			return []slog.Attr{suppressed.Requests()}
		})
	}
	want := []map[string]any{
		{
			"level":               logtest.LevelWarn,
			"suppressed_requests": float64(0),
		},
		{
			"level":               logtest.LevelWarn,
			"suppressed_requests": float64(2),
		},
	}
	got := logtest.Picked(logs.All(t, "gate.closed"), "level", "suppressed_requests")
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("written lines (-want +got):\n%s", diff)
	}
	wantBuilt := []throttle.Suppressed{
		{},
		{
			Events: 2,
		},
	}
	if diff := cmp.Diff(wantBuilt, built); diff != "" {
		t.Errorf("built lines (-want +got):\n%s", diff)
	}
}
