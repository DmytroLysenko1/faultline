package traffic_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

type pause struct {
	From, Until int
}

const ongoing = -1

func pauseOf(silent traffic.Pause) pause {
	switch {
	case silent == traffic.Pause{}:
		return pause{}
	case silent.Until.IsZero():
		return pause{
			From:  second(silent.From),
			Until: ongoing,
		}
	}
	return pause{
		From:  second(silent.From),
		Until: second(silent.Until),
	}
}

func (h *harness) silences() map[int]pause {
	named := make(map[int]pause)
	for i := range h.log.Windows {
		window := &h.log.Windows[i]
		if silent := pauseOf(window.Silent); silent != (pause{}) {
			named[second(window.From)] = silent
		}
	}
	return named
}

func everySecond(from, to int) []int {
	seconds := make([]int, 0, to-from+1)
	for each := from; each <= to; each++ {
		seconds = append(seconds, each)
	}
	return seconds
}

func TestAWindowIsCompleteFromTheFirstWindowNoLostSpanCouldReach(t *testing.T) {
	limits := testLimits()
	want := map[int]int{
		0:  40,
		9:  40,
		10: 50,
	}
	got := make(map[int]int, len(want))
	for received := range want {
		got[received] = second(limits.CompleteFrom(at(received)))
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("start of the first complete window by receive time (-want +got):\n%s", diff)
	}
}

func times(stamped, received int) batch.Times {
	return batch.Times{
		ReceivedAt: at(received),
		StampedAt:  at(stamped),
		WrittenAt:  at(received),
	}
}

func TestTheBoundFollowsTheJournal(t *testing.T) {
	type args struct {
		From     traffic.Continuity
		Received batch.Batch
		Gap      bool
	}
	paused := traffic.Continuity{
		Since: at(0),
		Heard: at(50),
		Pauses: []traffic.Pause{
			{
				From:  at(10),
				Until: at(40),
			},
		},
	}
	tests := []struct {
		Name string
		Args args
		Want traffic.Continuity
	}{
		{
			Name: "a heartbeat settles no unknown bound",
			Args: args{
				Received: batch.Heartbeat(times(60, 60)),
			},
		},
		{
			Name: "a heartbeat after a gap settles no unknown bound",
			Args: args{
				Received: batch.Heartbeat(times(60, 60)),
				Gap:      true,
			},
		},
		{
			Name: "the first export settles an unknown bound",
			Args: args{
				Received: *topologytest.Export(at(60)),
			},
			Want: topologytest.KnownSince(at(60)),
		},
		{
			Name: "an export 14 s after the last one",
			Args: args{
				From:     paused,
				Received: *topologytest.Export(at(64)),
			},
			Want: traffic.Continuity{
				Since:  at(0),
				Heard:  at(64),
				Pauses: paused.Pauses,
			},
		},
		{
			Name: "an export 15 s after the last one ends a pause",
			Args: args{
				From:     paused,
				Received: *topologytest.Export(at(65)),
			},
			Want: traffic.Continuity{
				Since: at(0),
				Heard: at(65),
				Pauses: []traffic.Pause{
					{
						From:  at(10),
						Until: at(40),
					},
					{
						From:  at(50),
						Until: at(65),
					},
				},
			},
		},
		{
			Name: "a heartbeat is no export",
			Args: args{
				From:     paused,
				Received: batch.Heartbeat(times(90, 90)),
			},
			Want: paused,
		},
		{
			Name: "an export after a gap moves the bound and forgets the pauses",
			Args: args{
				From:     paused,
				Received: *topologytest.Export(at(90)),
				Gap:      true,
			},
			Want: topologytest.KnownSince(at(90)),
		},
		{
			Name: "a heartbeat after a gap moves the bound, the last export stays",
			Args: args{
				From:     paused,
				Received: batch.Heartbeat(times(90, 90)),
				Gap:      true,
			},
			Want: traffic.Continuity{
				Since: at(90),
				Heard: at(50),
			},
		},
		{
			Name: "the clock of the writer is behind the clock of the journal",
			Args: args{
				Received: batch.Batch{
					Times: times(100, 40),
				},
			},
			Want: traffic.Continuity{
				Since: at(100),
				Heard: at(40),
			},
		},
		{
			Name: "the clock of the journal is behind the last receive time",
			Args: args{
				From: paused,
				Received: batch.Batch{
					Times: times(40, 90),
				},
				Gap: true,
			},
			Want: topologytest.KnownSince(at(90)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			got := tt.Args.From.Clone()

			got.Follow(&tt.Args.Received, !tt.Args.Gap)

			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("continuity (-want +got):\n%s", diff)
			}
		})
	}
}

func (h *harness) hearUndated(seconds ...int) {
	h.t.Helper()
	for _, each := range seconds {
		h.batch(at(each), time.Unix(0, 0), func() {})
	}
}

func TestAPauseBeforeTheFirstDatedSpanIsNamed(t *testing.T) {
	h := newHarness(t, testLimits())
	h.hearUndated(0, 30)
	h.hear(everySecond(31, 131)...)
	want := make(map[int]pause)
	for start := -30; start < 70; start += 10 {
		want[start] = pause{0, 30}
	}
	if diff := cmp.Diff(want, h.silences()); diff != "" {
		t.Errorf("pauses named by the windows (-want +got):\n%s", diff)
	}
}

func TestTheLongerPauseIsNamed(t *testing.T) {
	tests := []struct {
		Name string
		Args []int
		Beat int
		Want pause
	}{
		{
			Name: "a finished pause longer than the ongoing one",
			Args: []int{70, 100, 105},
			Beat: 125,
			Want: pause{70, 100},
		},
		{
			Name: "an ongoing pause longer than the finished one",
			Args: []int{70, 86},
			Beat: 106,
			Want: pause{86, ongoing},
		},
		{
			Name: "the longer of two finished pauses",
			Args: []int{70, 100, 120, 125},
			Beat: 126,
			Want: pause{70, 100},
		},
		{
			Name: "14 s are no pause",
			Args: []int{70, 84},
			Beat: 98,
		},
		{
			Name: "15 s finished",
			Args: []int{70, 85},
			Beat: 95,
			Want: pause{70, 85},
		},
		{
			Name: "15 s ongoing",
			Args: []int{70},
			Beat: 85,
			Want: pause{70, ongoing},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			h := newHarness(t, testLimits())
			h.hear(everySecond(0, 70)...)
			h.hear(tt.Args...)
			h.heartbeat(at(tt.Beat))
			last := h.log.Windows[len(h.log.Windows)-1]
			if diff := cmp.Diff(tt.Want, pauseOf(last.Silent)); diff != "" {
				t.Errorf("pause named by the window at %d s (-want +got):\n%s", second(last.From), diff)
			}
		})
	}
}

func TestAPauseIsNamedUpToTheFirstCompleteWindowAfterIt(t *testing.T) {
	h := newHarness(t, testLimits())
	h.hear(everySecond(0, 100)...)
	h.hear(everySecond(125, 260)...)
	const idleBlock = 40
	want := map[int]pause{
		idleBlock: {100, 125},
	}
	for start := 60; start < 160; start += 10 {
		want[start] = pause{100, 125}
	}
	if diff := cmp.Diff(want, h.silences()); diff != "" {
		t.Errorf("pause of 25 s by window start (-want +got):\n%s", diff)
	}
	if kept := len(h.traffic.Continuity.Pauses); kept != 0 {
		t.Errorf("%d pauses kept after their last window closed, want 0", kept)
	}
}

func (h *harness) pauseFor(lengths ...time.Duration) {
	for _, length := range lengths {
		h.traffic.Continuity.Follow(topologytest.Export(h.traffic.Continuity.Heard.Add(length)), true)
	}
}

func shrinking(from time.Duration, count int) []time.Duration {
	lengths := make([]time.Duration, count)
	for i := range lengths {
		lengths[i] = from - time.Duration(i)*time.Millisecond
	}
	return lengths
}

func TestPausesAreBounded(t *testing.T) {
	tests := []struct {
		Name string
		Args []time.Duration
		Want int
	}{
		{
			Name: "a thousand ever shorter pauses",
			Args: shrinking(time.Minute, 1000),
			Want: 8,
		},
		{Name: "a longer pause replaces the shorter ones before it", Args: []time.Duration{
			16 * time.Second, 17 * time.Second, 18 * time.Second, 19 * time.Second, 20 * time.Second, 21 * time.Second,
			22 * time.Second, 23 * time.Second,
		}, Want: 1},
		{
			Name: "a pause replaces one of its length",
			Args: []time.Duration{time.Minute, time.Minute},
			Want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			h := newHarness(t, testLimits())
			h.pauseFor(tt.Args...)
			if got := len(h.traffic.Continuity.Pauses); got != tt.Want {
				t.Errorf("%d pauses kept, want %d", got, tt.Want)
			}
		})
	}
}

func shorterAndShorter(count int) []traffic.Pause {
	pauses := make([]traffic.Pause, count)
	from := 0
	for i := range pauses {
		until := from + 40 - i
		pauses[i] = traffic.Pause{
			From:  at(from),
			Until: at(until),
		}
		from = until
	}
	return pauses
}

func TestASavedContinuityIsResumedOnlyIfThisProgramCouldHaveWrittenIt(t *testing.T) {
	const newest, stamped = 1000, 1030
	pausedAt := func(edges ...int) traffic.Continuity {
		kept := topologytest.KnownSince(at(newest))
		for i := 0; i < len(edges); i += 2 {
			kept.Pauses = append(kept.Pauses, traffic.Pause{
				From:  at(edges[i]),
				Until: at(edges[i+1]),
			})
		}
		return kept
	}
	refused := []error{checkpoint.ErrCorrupt, traffic.ErrBrokenContinuity}
	tests := []struct {
		Name    string
		Args    traffic.Continuity
		Want    traffic.Continuity
		WantErr []error
		Says    string
	}{
		{
			Name: "an unknown one",
		},
		{
			Name: "the last export is the newest record",
			Args: topologytest.KnownSince(at(newest)),
			Want: topologytest.KnownSince(at(newest)),
		},
		{
			Name:    "the last export is later than the newest record",
			Args:    topologytest.KnownSince(at(newest).Add(1)),
			WantErr: refused,
			Says:    fmt.Sprintf("the newest record at %s", at(newest)),
		},
		{
			Name: "the start is the newest stamp of the journal",
			Args: traffic.Continuity{
				Since: at(stamped),
				Heard: at(newest),
			},
			Want: traffic.Continuity{
				Since: at(stamped),
				Heard: at(newest),
			},
		},
		{
			Name: "the start is later than every clock of the body",
			Args: traffic.Continuity{
				Since: at(stamped).Add(1),
				Heard: at(newest),
			},
		},
		{
			Name: "a start without a last export",
			Args: traffic.Continuity{
				Since: at(newest),
			},
			WantErr: refused,
			Says:    "only one of its start and its last export is known",
		},
		{
			Name: "a last export without a start",
			Args: traffic.Continuity{
				Heard: at(newest),
			},
			WantErr: refused,
			Says:    "only one of its start and its last export is known",
		},
		{
			Name: "pauses without a start",
			Args: traffic.Continuity{
				Pauses: shorterAndShorter(1),
			},
			WantErr: refused,
			Says:    "pause 1 of 1 ends after the last export",
		},
		{
			Name: "eight pauses",
			Args: traffic.Continuity{
				Since:  at(0),
				Heard:  at(newest),
				Pauses: shorterAndShorter(8),
			},
			Want: traffic.Continuity{
				Since:  at(0),
				Heard:  at(newest),
				Pauses: shorterAndShorter(8),
			},
		},
		{
			Name: "nine pauses",
			Args: traffic.Continuity{
				Since:  at(0),
				Heard:  at(newest),
				Pauses: shorterAndShorter(9),
			},
			WantErr: refused,
			Says:    "9 pauses, at most 8 are kept",
		},
		{
			Name: "a pause up to the last export",
			Args: pausedAt(900, newest),
			Want: pausedAt(900, newest),
		},
		{
			Name:    "a pause that ends after the last export",
			Args:    pausedAt(900, newest+1),
			WantErr: refused,
			Says:    "pause 1 of 1 ends after the last export",
		},
		{
			Name: "a pause of 15 s",
			Args: pausedAt(900, 915),
			Want: pausedAt(900, 915),
		},
		{
			Name:    "a pause of 14 s",
			Args:    pausedAt(900, 914),
			WantErr: refused,
			Says:    "pause 1 of 1 is shorter than 15s",
		},
		{
			Name:    "an empty pause",
			Args:    pausedAt(900, 900),
			WantErr: refused,
			Says:    "pause 1 of 1 is shorter than 15s",
		},
		{
			Name:    "a pause backwards",
			Args:    pausedAt(900, 800),
			WantErr: refused,
			Says:    "pause 1 of 1 is shorter than 15s",
		},
		{
			Name:    "a pause of 6 s that ends after the last export",
			Args:    pausedAt(newest-5, newest+1),
			WantErr: refused,
			Says:    "pause 1 of 1 is shorter than 15s",
		},
		{
			Name:    "a third pause longer than the second but not than the first",
			Args:    pausedAt(600, 700, 750, 780, 800, 850),
			WantErr: refused,
			Says:    "pause 3 of 3 is not both later and shorter than the one before it",
		},
		{
			Name:    "a pause as long as the one before it",
			Args:    pausedAt(700, 750, 800, 850),
			WantErr: refused,
			Says:    "pause 2 of 2 is not both later and shorter than the one before it",
		},
		{
			Name:    "a pause that begins inside the one before it",
			Args:    pausedAt(700, 750, 749, 780),
			WantErr: refused,
			Says:    "pause 2 of 2 is not both later and shorter than the one before it",
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if len(tt.WantErr) != 0 && tt.Says == "" {
				t.Fatal("a refused row must say its reason")
			}
			h := newHarness(t, testLimits())
			h.traffic.Continuity = traffic.Continuity{}
			h.heartbeat(at(newest))

			err := h.traffic.Resume(tt.Args, at(stamped))

			for _, want := range tt.WantErr {
				if !errors.Is(err, want) {
					t.Errorf("Resume: %v, want %v", err, want)
				}
			}
			if len(tt.WantErr) == 0 && err != nil {
				t.Errorf("Resume: %v", err)
			}
			if err != nil && !strings.HasSuffix(err.Error(), tt.Says) {
				t.Errorf("Resume: %v, want the reason %q", err, tt.Says)
			}
			if diff := cmp.Diff(tt.Want, h.traffic.Continuity); diff != "" {
				t.Errorf("continuity after Resume (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheCallerKeepsThePausesItResumedFrom(t *testing.T) {
	saved := traffic.Continuity{
		Since:  at(0),
		Heard:  at(200),
		Pauses: shorterAndShorter(3),
	}
	h := newHarness(t, testLimits())
	h.heartbeat(at(200))
	if err := h.traffic.Resume(saved, at(200)); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	h.pauseFor(time.Minute)

	if diff := cmp.Diff(shorterAndShorter(3), saved.Pauses); diff != "" {
		t.Errorf("pauses of the caller after a longer one ended (-want +got):\n%s", diff)
	}
}

func TestABoundTakenFromTheClockOfTheWriterIsResumed(t *testing.T) {
	h := newHarness(t, testLimits())
	h.heartbeat(at(1000))

	if err := h.traffic.Resume(topologytest.KnownSince(at(1000)), at(970)); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if diff := cmp.Diff(topologytest.KnownSince(at(1000)), h.traffic.Continuity); diff != "" {
		t.Errorf("continuity after Resume (-want +got):\n%s", diff)
	}
}

func TestTheLongestPauseStays(t *testing.T) {
	h := newHarness(t, testLimits())
	h.pauseFor(shrinking(time.Minute, 20)...)
	longest := h.traffic.Continuity.Pauses[0]
	if got := longest.Until.Sub(longest.From); got != time.Minute {
		t.Errorf("the longest pause kept is %s, want 1m0s", got)
	}
}

func TestAKeptPauseIsInTheJournal(t *testing.T) {
	h := newHarness(t, testLimits())
	inJournal := make(map[traffic.Pause]bool)
	for _, length := range shrinking(time.Minute, 20) {
		from := h.traffic.Continuity.Heard
		h.pauseFor(length)
		inJournal[traffic.Pause{
			From:  from,
			Until: from.Add(length),
		}] = true
	}
	kept := h.traffic.Continuity.Pauses
	invented := slices.DeleteFunc(slices.Clone(kept), func(each traffic.Pause) bool {
		return inJournal[each]
	})
	if len(invented) != 0 || !kept[len(kept)-1].Until.Equal(h.traffic.Continuity.Heard) {
		t.Errorf("pauses not in the journal %v, want none; the newest kept is %v", invented, kept[len(kept)-1])
	}
}

func TestAStepBackOfTheClockMakesNoPause(t *testing.T) {
	h := newHarness(t, testLimits())
	for _, received := range []int{1, 2, -28, -27, 3, 4} {
		h.traffic.Continuity.Follow(topologytest.Export(at(received)), true)
	}
	if diff := cmp.Diff(traffic.Continuity{
		Since: base.Add(-longKnown),
		Heard: at(4),
	}, h.traffic.Continuity); diff != "" {
		t.Errorf("after the clock stepped back by 30 s (-want +got):\n%s", diff)
	}
}

type readingSink struct {
	countingSink

	bins    []byte
	latency int
}

func (s *readingSink) Row(row traffic.Row) {
	s.countingSink.Row(row)
	row.Names()
	row.OperationName()
	s.bins = row.AppendLatency(s.bins[:0])
	s.latency += len(s.bins)
}

func TestHearingRecordingAndRetiringAllocateNothing(t *testing.T) {
	for name, step := range map[string]time.Duration{
		"an export a second":      time.Second,
		"an export every 20 s":    20 * time.Second,
		"an export every 5 min":   5 * time.Minute,
		"every window is retired": windowSize,
	} {
		t.Run(name, func(t *testing.T) {
			sink := &readingSink{}
			built, err := traffic.New(testLimits(), sink, nil)
			if err != nil {
				t.Fatalf("traffic.New: %v", err)
			}
			now := base
			export, served := topologytest.Export(now), servedBy(t, "cart", now, operation.Operation{})
			beat := func() {
				now = now.Add(step)
				served.Interval = timed(now)
				export.Times, export.Latest = batch.AtOnce(now), served.Interval
				built.Continuity.Follow(export, true)
				built.Begin(export, false)
				built.RecordServed(cartNode, served)
				built.End()
			}
			for range allocRuns {
				beat()
			}
			if allocations := testing.AllocsPerRun(allocRuns, beat); allocations != 0 {
				t.Errorf("%.0f allocations a record, want 0", allocations)
			}
			if sink.rows == 0 || sink.latency == 0 {
				t.Errorf("%d rows given with %d bytes of latency, want some of both", sink.rows, sink.latency)
			}
		})
	}
}
