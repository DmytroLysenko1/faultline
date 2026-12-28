package stream_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func TestAcceptanceFRSTR001AtLeastNineEarlyResultsBeforeTheFinalOne(t *testing.T) {
	r := newRun(t, true)
	window := config.WindowOf(at(0))
	const eventsPerSecond = 1000
	for second := range int(windowSize.Seconds()) {
		events := make([]event, eventsPerSecond)
		for i := range events {
			events[i] = event{
				key: 1,
				at:  window.Start.Add(time.Duration(second)*time.Second + time.Duration(i)*time.Millisecond),
			}
		}
		r.apply(batch{
			receivedAt: window.Start.Add(time.Duration(second+1) * time.Second),
			events:     events,
		})
		r.windows.FireEarly(everything())
	}
	r.apply(heartbeat(flushAfter(window.End)))

	type summary struct {
		NineEarlyBeforeFinal bool
		FinalRequests        uint64
	}
	early, final := 0, finalPane{}
	for _, pane := range r.recorder.log {
		if pane.Kind != stream.PaneEarly {
			final = pane
			break
		}
		early++
	}
	want := summary{NineEarlyBeforeFinal: true, FinalRequests: eventsPerSecond * uint64(windowSize/time.Second)}
	if diff := cmp.Diff(want, summary{NineEarlyBeforeFinal: early >= 9, FinalRequests: final.Requests}); diff != "" {
		t.Errorf("FR-STR-001 mismatch (-want +got):\n%s", diff)
	}
}

func TestProtocolViolationsPanic(t *testing.T) {
	tests := []struct {
		name string
		args func(r *run)
	}{
		{name: "Locate outside a batch", args: func(r *run) { r.windows.Locate(1, at(0)) }},
		{name: "Classify outside a batch", args: func(r *run) { r.windows.Classify(at(0)) }},
		{name: "Drop outside a batch", args: func(r *run) { r.windows.Drop(stream.PlacementDroppedLate) }},
		{name: "End outside a batch", args: func(r *run) { r.windows.End() }},
		{name: "Begin twice", args: func(r *run) {
			begin(r.windows, stream.Mark{}, at(0))
			begin(r.windows, stream.Mark{}, at(0))
		}},
		{name: "Drop of a placed event", args: func(r *run) {
			begin(r.windows, stream.Mark{}, at(0))
			r.windows.Drop(stream.PlacementOnTime)
		}},
		{name: "new series beyond capacity", args: fillBeyondCapacity},
		{name: "Retire of a live window", args: func(r *run) {
			openAt(r, at(0))
			r.windows.Retire(config.WindowOf(at(0)))
		}},
		{name: "Retire of the first live window", args: func(r *run) {
			openAt(r, at(0))
			r.windows.Retire(r.windows.FirstLive(at(0)))
		}},
		{name: "a second window expires before the first is retired", args: func(r *run) {
			openAt(r, at(0))
			openAt(r, at(10*time.Second))
			markAt(r, at(40*time.Second))
			markAt(r, at(50*time.Second))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRun(t, false)
			defer func() {
				if recover() == nil {
					t.Fatal("protocol violation did not panic")
				}
			}()
			tt.args(r)
		})
	}
}

func openAt(r *run, t time.Time) {
	r.windows.Begin(stream.Mark{
		Time:  t,
		Known: true,
	}, t)
	r.windows.Locate(1, t)
	r.windows.End()
}

func markAt(r *run, t time.Time) {
	r.windows.Begin(stream.Mark{
		Time:  t,
		Known: true,
	}, t)
	r.windows.End()
}

func TestAnExpiredWindowWaitsForItsRetirement(t *testing.T) {
	r := newRun(t, false)
	openAt(r, at(0))
	openAt(r, at(10*time.Second))
	_, early := r.windows.Expired()
	markAt(r, at(40*time.Second))
	first, expired := r.windows.Expired()
	markAt(r, at(49*time.Second))
	waits := len(r.recorder.retired)
	r.windows.Retire(first)
	r.windows.Retire(first)
	released := len(r.recorder.retired)
	_, more := r.windows.Expired()
	markAt(r, at(50*time.Second))
	second, _ := r.windows.Expired()

	type lifetime struct {
		Early, Expired, More bool
		First, Second        stream.Window
		Waits, Released      int
	}
	want := lifetime{
		Expired:  true,
		First:    config.WindowOf(at(0)),
		Second:   config.WindowOf(at(10 * time.Second)),
		Released: 1,
	}
	got := lifetime{
		Early:    early,
		Expired:  expired,
		More:     more,
		First:    first,
		Second:   second,
		Waits:    waits,
		Released: released,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("a window from its expiry to its release (-want +got):\n%s", diff)
	}
}

func TestRetiringAnOlderWindowLeavesTheNewerOneInItsSlot(t *testing.T) {
	r := newRun(t, false)
	ring := time.Duration(config.Slots()) * windowSize
	openAt(r, at(0))

	r.windows.Retire(config.WindowOf(at(-ring)))

	if len(r.recorder.retired) != 0 || !r.windows.Has(1) {
		t.Errorf("retiring the window one ring earlier released %v; want the live window kept", r.recorder.retired)
	}
}

func TestTheFirstLiveWindowOfAMarkIsWhereRetirementStops(t *testing.T) {
	r := newRun(t, false)
	want := []time.Time{at(-30 * time.Second), at(-30 * time.Second), at(-20 * time.Second)}
	got := []time.Time{
		r.windows.FirstLive(at(0)).Start,
		r.windows.FirstLive(at(10*time.Second - 1)).Start,
		r.windows.FirstLive(at(10 * time.Second)).Start,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("start of the first live window at 0 s, just before 10 s and at 10 s (-want +got):\n%s", diff)
	}
}

func TestWatermarkThatMovesBackDoesNotMoveTheWindowsBack(t *testing.T) {
	r := newRun(t, false)
	begin(r.windows, stream.Mark{
		Time:  at(time.Minute),
		Known: true,
	}, at(time.Minute))
	r.windows.End()

	begin(r.windows, stream.Mark{
		Time:  at(-time.Hour),
		Known: true,
	}, at(-time.Hour))
	placement := r.windows.Classify(at(0))
	r.windows.End()
	begin(r.windows, stream.Mark{}, at(0))
	afterUnknown := r.windows.Classify(at(0))
	r.windows.End()

	want := []stream.Placement{stream.PlacementDroppedLate, stream.PlacementDroppedLate}
	if diff := cmp.Diff(want, []stream.Placement{placement, afterUnknown}); diff != "" {
		t.Errorf("placement of an event 60 s behind the highest watermark (-want +got):\n%s", diff)
	}
}

func fillBeyondCapacity(r *run) {
	begin(r.windows, stream.Mark{
		Time:  at(0),
		Known: true,
	}, at(0))
	for key := range capacity + 1 {
		r.windows.Locate(key, at(0))
	}
}

func TestSeriesLifecycle(t *testing.T) {
	r := newRun(t, false)
	begin(r.windows, stream.Mark{
		Time:  at(0),
		Known: true,
	}, at(0))
	_, _, first := r.windows.Locate(1, at(0))
	_, _, second := r.windows.Locate(1, at(time.Second))
	r.windows.End()
	open, liveLen, liveCapacity := r.windows.Has(1), r.windows.Len(), r.windows.Capacity()
	r.apply(heartbeat(flushAfter(at(0))))

	type lifecycle struct {
		Created, CreatedAgain, OpenAfterPlacement, OpenAfterFlush bool
		LiveLen, LiveCapacity, Len, Capacity                      int
		Closed                                                    []int
	}
	want := lifecycle{Created: true, OpenAfterPlacement: true, LiveLen: 1, LiveCapacity: capacity, Capacity: capacity,
		Closed: []int{1}}
	got := lifecycle{Created: first, CreatedAgain: second, OpenAfterPlacement: open, OpenAfterFlush: r.windows.Has(1),
		LiveLen: liveLen, LiveCapacity: liveCapacity, Len: r.windows.Len(), Capacity: r.windows.Capacity(),
		Closed: r.recorder.closed}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("series lifecycle mismatch (-want +got):\n%s", diff)
	}
}

func TestClosedSeriesFreeCapacityForNewKeys(t *testing.T) {
	r := newRun(t, false)
	events := make([]event, capacity)
	for i := range events {
		events[i] = event{key: i, at: at(0)}
	}
	r.apply(batch{receivedAt: at(0), events: events})
	r.apply(heartbeat(flushAfter(at(0))))

	r.apply(singleEvent(at(10*time.Minute), at(10*time.Minute)))

	if diff := cmp.Diff([2]int{1, capacity}, [2]int{r.windows.Len(), len(r.recorder.closed)}); diff != "" {
		t.Errorf("[Len, Closed calls] mismatch (-want +got):\n%s", diff)
	}
}

func TestConfigReportsEveryBrokenRuleAgainstItsField(t *testing.T) {
	tests := []struct {
		name string
		args stream.Config
		want []string
	}{
		{
			name: "defaults",
			args: config,
		},
		{
			name: "zero window",
			args: stream.Config{
				Delay:        delay,
				SlackWindows: 1,
			},
			want: []string{
				"stream.Size: 0s must be positive",
			},
		},
		{
			name: "negative window",
			args: stream.Config{
				Size:         -time.Second,
				SlackWindows: 1,
			},
			want: []string{
				"stream.Size: -1s must be positive",
			},
		},
		{
			name: "negative delay",
			args: stream.Config{
				Size:         windowSize,
				Delay:        -1,
				SlackWindows: 1,
			},
			want: []string{
				"stream.Delay: -1ns must not be below 0s",
			},
		},
		{
			name: "negative lateness",
			args: stream.Config{
				Size:            windowSize,
				AllowedLateness: -1,
				SlackWindows:    1,
			},
			want: []string{
				"stream.AllowedLateness: -1ns must not be below 0s",
			},
		},
		{
			name: "no slack",
			args: stream.Config{
				Size: windowSize,
			},
			want: []string{
				"stream.SlackWindows: 0 must not be below 1",
			},
		},
		{
			name: "every field broken",
			args: stream.Config{
				Size:            -time.Second,
				Delay:           -time.Second,
				AllowedLateness: -time.Second,
				SlackWindows:    -1,
			},
			want: []string{
				"stream.Size: -1s must be positive",
				"stream.Delay: -1s must not be below 0s",
				"stream.AllowedLateness: -1s must not be below 0s",
				"stream.SlackWindows: -1 must not be below 1",
			},
		},
		{
			name: "too many live windows",
			args: stream.Config{
				Size:         time.Second,
				Delay:        time.Hour,
				SlackWindows: 1,
			},
			want: []string{
				"stream.Size: live windows of 1s for delay 1h0m0s, lateness 0s and slack 1 must not be above 256 per series",
			},
		},
		{
			name: "one live window too many",
			args: stream.Config{
				Size:         time.Second,
				Delay:        254 * time.Second,
				SlackWindows: 2,
			},
			want: []string{
				"stream.Size: live windows of 1s for delay 4m14s, lateness 0s and slack 2 must not be above 256 per series",
			},
		},
		{
			name: "as many live windows as fit",
			args: stream.Config{
				Size:         time.Second,
				Delay:        254 * time.Second,
				SlackWindows: 1,
			},
		},
		{
			name: "delay plus lateness overflows",
			args: stream.Config{
				Size:            time.Second,
				Delay:           math.MaxInt64,
				AllowedLateness: time.Second,
				SlackWindows:    1,
			},
			want: []string{
				"stream.AllowedLateness: 1s must not be above 0s left by stream.Delay (2562047h47m16.854775807s)",
			},
		},
		{
			name: "delay plus lateness overflows next to a zero window and no slack",
			args: stream.Config{
				Delay:           math.MaxInt64,
				AllowedLateness: time.Second,
			},
			want: []string{
				"stream.Size: 0s must be positive",
				"stream.SlackWindows: 0 must not be below 1",
				"stream.AllowedLateness: 1s must not be above 0s left by stream.Delay (2562047h47m16.854775807s)",
			},
		},
		{
			name: "huge delay and lateness",
			args: stream.Config{
				Size:            time.Second,
				Delay:           1 << 62,
				AllowedLateness: 1 << 62,
				SlackWindows:    1,
			},
			want: []string{
				"stream.AllowedLateness: 1281023h53m38.427387904s must not be above 1281023h53m38.427387903s left by stream.Delay (1281023h53m38.427387904s)",
			},
		},
		{
			name: "delay plus lateness overflows with a huge window",
			args: stream.Config{
				Size:            math.MaxInt64,
				Delay:           math.MaxInt64 / 2,
				AllowedLateness: math.MaxInt64/2 + 10,
				SlackWindows:    1,
			},
			want: []string{
				"stream.AllowedLateness: 1281023h53m38.427387913s must not be above 1281023h53m38.427387904s left by stream.Delay (1281023h53m38.427387903s)",
			},
		},
		{
			name: "huge slack",
			args: stream.Config{
				Size:         windowSize,
				SlackWindows: math.MaxInt,
			},
			want: []string{
				"stream.SlackWindows: 9223372036854775807 must not be above 256",
			},
		},
		{
			name: "huge window with a tiny delay",
			args: stream.Config{
				Size:         math.MaxInt64,
				Delay:        2,
				SlackWindows: 1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.args.Validate()

			if diff := cmp.Diff(tt.want, fielderrtest.Lines(err)); diff != "" {
				t.Errorf("refusals mismatch (-want +got):\n%s", diff)
			}
			if got, want := errors.Is(err, stream.ErrInvalidConfig), tt.want != nil; got != want {
				t.Errorf("Validate() = %v, ErrInvalidConfig %t, want %t", err, got, want)
			}
		})
	}
}

func TestSlotsCoverDelayLatenessTheCurrentWindowAndSlack(t *testing.T) {
	tests := []struct {
		name string
		args stream.Config
		want int
	}{
		{name: "defaults: 6 for delay + lateness, 1 current, 2 slack", args: config, want: 9},
		{name: "partial window rounds up", args: stream.Config{Size: windowSize, Delay: time.Second, SlackWindows: 1},
			want: 3},
		{name: "window wider than the delay", args: stream.Config{Size: math.MaxInt64, Delay: 2, SlackWindows: 1},
			want: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.Slots()); diff != "" {
				t.Errorf("Slots() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	recorder := newRecorder(t)
	tests := []struct {
		name    string
		args    stream.Options
		sink    stream.Sink[int, cell]
		wantErr error
	}{
		{name: "zero capacity", args: stream.Options{}, sink: recorder, wantErr: stream.ErrInvalidOptions},
		{name: "huge capacity", args: stream.Options{Capacity: math.MaxInt32}, sink: recorder,
			wantErr: stream.ErrInvalidOptions},
		{name: "no sink", args: stream.Options{Capacity: 1}, wantErr: stream.ErrInvalidOptions},
		{name: "invalid config", args: stream.Options{Capacity: 1}, sink: recorder, wantErr: stream.ErrInvalidConfig},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config
			if errors.Is(tt.wantErr, stream.ErrInvalidConfig) {
				cfg.SlackWindows = 0
			}
			if _, err := stream.New(cfg, tt.args, tt.sink); !errors.Is(err, tt.wantErr) {
				t.Fatalf("New() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestWatermarkFollowsTheLatestCandidateAndNeverPassesReceiveTime(t *testing.T) {
	watermark, err := stream.NewWatermark(config)
	if err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		receivedAt time.Time
		candidate  stream.Mark
	}{
		{receivedAt: at(time.Minute), candidate: stream.Mark{Time: at(time.Minute), Known: true}},
		{receivedAt: at(2 * time.Minute), candidate: stream.Mark{Time: at(90 * time.Second), Known: true}},
		{receivedAt: at(3 * time.Minute), candidate: stream.Mark{Time: at(0), Known: true}},
		{receivedAt: at(4 * time.Minute), candidate: stream.Mark{}},
		{receivedAt: at(5 * time.Minute), candidate: stream.Mark{Time: at(time.Hour), Known: true}},
		{receivedAt: at(4 * time.Minute), candidate: stream.Mark{}},
	}
	got := make([]time.Time, 0, len(steps))
	for _, step := range steps {
		got = append(got, watermark.Advance(step.receivedAt, step.candidate).Time)
	}

	want := []time.Time{
		at(30 * time.Second), at(time.Minute), at(time.Minute), at(time.Minute), at(4*time.Minute + 30*time.Second),
		at(4*time.Minute + 30*time.Second),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("watermark after each batch mismatch (-want +got):\n%s", diff)
	}
	wantMarks := []time.Time{at(0), at(5 * time.Minute), want[len(want)-1]}
	gotMarks := []time.Time{watermark.CoverageStart.Time, watermark.MaxReceivedAt.Time, watermark.Current.Time}
	if diff := cmp.Diff(wantMarks, gotMarks); diff != "" {
		t.Errorf("[CoverageStart, MaxReceivedAt, Current] mismatch (-want +got):\n%s", diff)
	}
}

func TestAnchorPrefersTheBatchCandidateThenTheLatestCandidateThenReceiveTime(t *testing.T) {
	watermark, err := stream.NewWatermark(config)
	if err != nil {
		t.Fatal(err)
	}
	beforeAnyCandidate := watermark.Anchor(stream.Mark{}, at(time.Minute))
	watermark.Advance(at(2*time.Minute), stream.Mark{Time: at(90 * time.Second), Known: true})

	want := []time.Time{at(time.Minute), at(90 * time.Second), at(80 * time.Second), at(3 * time.Minute)}
	got := []time.Time{
		beforeAnyCandidate,
		watermark.Anchor(stream.Mark{}, at(3*time.Minute)),
		watermark.Anchor(stream.Mark{Time: at(80 * time.Second), Known: true}, at(3*time.Minute)),
		watermark.Anchor(stream.Mark{Time: at(time.Hour), Known: true}, at(3*time.Minute)),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("anchors [no candidate yet, batch without candidate, batch with candidate] (-want +got):\n%s", diff)
	}
}

func TestWindowOfStaysCorrectAtTheEdgesOfUnixNanoseconds(t *testing.T) {
	for _, nanos := range []int64{math.MinInt64, math.MaxInt64} {
		instant := time.Unix(0, nanos)
		window := config.WindowOf(instant)
		if instant.Before(window.Start) || !instant.Before(window.End) {
			t.Errorf("WindowOf(%d) = [%s, %s), does not contain the instant %s", nanos, window.Start, window.End, instant)
		}
	}
}

func TestNewWatermarkRejectsAnInvalidConfig(t *testing.T) {
	if _, err := stream.NewWatermark(stream.Config{}); !errors.Is(err, stream.ErrInvalidConfig) {
		t.Fatalf("NewWatermark(zero config) = %v, want ErrInvalidConfig", err)
	}
}
