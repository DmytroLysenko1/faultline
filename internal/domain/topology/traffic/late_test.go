package traffic_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

const arrival = 200

func lateBy(t *testing.T, age time.Duration) []topologytest.LoggedLateness {
	t.Helper()
	h := newHarness(t, testLimits())
	h.batch(at(arrival), at(arrival), func() {
		h.traffic.RecordServed(cartNode, servedBy(t, "cart", at(arrival).Add(-age), httpOperation("GET /")))
	})
	return h.log.Late
}

func TestALateSpanMarksItsWindow(t *testing.T) {
	windows := testLimits().Windows
	want := []topologytest.LoggedLateness{
		{
			Service: telemetrytest.Service("cart"),
			Lateness: traffic.Lateness{
				Window: windows.WindowOf(at(120)),
				Until:  at(210),
				By:     75 * time.Second,
			},
		},
	}
	if diff := cmp.Diff(want, lateBy(t, 75*time.Second)); diff != "" {
		t.Errorf("a span 75 s old (-want +got):\n%s", diff)
	}
	if inTime := lateBy(t, time.Minute); len(inTime) != 0 {
		t.Errorf("a span at the deadline is reported late: %+v", inTime)
	}
}

func TestALateCallMarksNoService(t *testing.T) {
	h := newHarness(t, testLimits())
	h.batch(at(arrival), at(arrival), func() {
		h.call(at(arrival-75), httpOperation("GET /"), false)
	})
	if len(h.log.Late) != 0 || h.traffic.Stats().Subjects.LateDropped != 1 {
		t.Errorf("reported %+v after %d dropped events; want the callee's own span to report, not the call",
			h.log.Late, h.traffic.Stats().Subjects.LateDropped)
	}
}

func markedWindows(late traffic.Lateness) int {
	return int(late.Until.Sub(late.Window.Start) / windowSize)
}

func TestALateSpanMarksUpToItsArrival(t *testing.T) {
	if got := markedWindows(lateBy(t, 75*time.Second)[0].Lateness); got != 9 {
		t.Errorf("a span of 120–130 s that came at 200 s marks %d windows, want 9 up to the window of its arrival", got)
	}
}

func TestABrokenClockMarksOneWindow(t *testing.T) {
	const day = 24 * time.Hour
	tests := []struct {
		Name string
		Args time.Duration
		Want int
	}{
		{
			Name: "10 min past the deadline",
			Args: 660 * time.Second,
			Want: 67,
		},
		{
			Name: "a nanosecond more",
			Args: 660*time.Second + 1,
			Want: 1,
		},
		{
			Name: "11 min old",
			Args: 670 * time.Second,
			Want: 1,
		},
		{
			Name: "three days old",
			Args: 3 * day,
			Want: 1,
		},
		{
			Name: "forty days old",
			Args: 40 * day,
			Want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if got := markedWindows(lateBy(t, tt.Args)[0].Lateness); got != tt.Want {
				t.Errorf("a span %s old marks %d windows, want %d", tt.Args, got, tt.Want)
			}
		})
	}
}

func TestALateSpanSaysHowLateItCame(t *testing.T) {
	for _, age := range []time.Duration{75 * time.Second, 670 * time.Second} {
		if got := lateBy(t, age)[0].Lateness.By; got != age {
			t.Errorf("a span %s old came %s late, want its whole age", age, got)
		}
	}
}
