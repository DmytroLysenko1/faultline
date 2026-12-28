package topology_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/red"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

const (
	cutSeed         = 20261225
	cutJournals     = 4
	cutCalls        = 1200
	cutsPerJournal  = 12
	cutServices     = 6
	cutSpacing      = 500 * time.Millisecond
	cutPairSpread   = 9 * time.Second
	cutRepeatOneIn  = 10
	cutRepeatWithin = 50 * time.Second
	cutPending      = 10_000
	cutWindows      = 6
	cutClosesIn     = 100 * time.Second
	halvesInExport  = 3
)

type arrival struct {
	at   time.Time
	span span.Span
}

type skewedSender struct {
	rng   *rand.Rand
	ahead []time.Duration
}

func newSkewedSender(rng *rand.Rand, most time.Duration) *skewedSender {
	ahead := make([]time.Duration, cutServices)
	for i := range ahead[1:] {
		ahead[i+1] = rng.N(most + 1)
	}
	ahead[0] = most
	return &skewedSender{
		rng:   rng,
		ahead: ahead,
	}
}

func (s *skewedSender) half(t *testing.T, side kind.Kind, trace uint64, service int, at time.Time) []arrival {
	t.Helper()
	sent := telemetrytest.NumberedSpan(t, side, trace, fmt.Sprintf("svc-%d", service))
	end := at.Add(s.ahead[service])
	sent.Interval = eventtime.FromUnixNanos(uint64(end.Add(-time.Millisecond).UnixNano()), uint64(end.UnixNano()))
	first := arrival{
		at:   at.Add(s.rng.N(cutPairSpread)),
		span: sent,
	}
	if s.rng.IntN(cutRepeatOneIn) != 0 {
		return []arrival{first}
	}
	return []arrival{first, {
		at:   first.at.Add(s.rng.N(cutRepeatWithin)),
		span: sent,
	}}
}

func (s *skewedSender) journal(t *testing.T) []batch.Batch {
	t.Helper()
	var arrivals []arrival
	for trace := range uint64(cutCalls) {
		at := telemetrytest.Epoch().Add(time.Duration(trace) * cutSpacing)
		caller := s.rng.IntN(cutServices)
		callee := (caller + 1 + s.rng.IntN(cutServices-1)) % cutServices
		arrivals = append(arrivals, s.half(t, kind.Client, trace+1, caller, at)...)
		arrivals = append(arrivals, s.half(t, kind.Server, trace+1, callee, at)...)
	}
	slices.SortStableFunc(arrivals, func(a, b arrival) int {
		return a.at.Compare(b.at)
	})
	var batches []batch.Batch
	for exported := range slices.Chunk(arrivals, halvesInExport) {
		spans := make([]span.Span, len(exported))
		for i := range exported {
			spans[i] = exported[i].span
		}
		batches = append(batches, receivedAt(t, exported[len(exported)-1].at, spans...))
	}
	return batches
}

type seriesCounts map[topologytest.Series]red.Counts

func (c seriesCounts) requests() uint64 {
	total := uint64(0)
	for series, counts := range c {
		if series.Kind == traffic.SeriesSubject {
			total += counts.Requests
		}
	}
	return total
}

func windowsOf(log *topologytest.WindowLog, size time.Duration) map[time.Time]seriesCounts {
	windows := map[time.Time]seriesCounts{}
	for i := range log.Windows {
		for at := log.Windows[i].From; at.Before(log.Windows[i].To); at = at.Add(size) {
			windows[at] = seriesCounts{}
		}
	}
	rows := log.Rows()
	for i := range rows {
		windows[rows[i].From][rows[i].Series] = rows[i].Counts
	}
	return windows
}

func windowsSince(t *testing.T, limits *topology.Limits, batches []batch.Batch, since time.Time) map[time.Time]seriesCounts {
	t.Helper()
	builder, log := loggedBuilder(t, limits)
	builder.Traffic.Continuity = topologytest.KnownSince(since)
	for i := range batches {
		builder.Follow(&batches[i], true)
		builder.Apply(&batches[i])
	}
	return windowsOf(log, limits.Windows.Size)
}

func TestNoWindowIsShortAfterACutJournal(t *testing.T) {
	const small, usual, large = 2 * time.Second, 10 * time.Second, time.Minute
	for _, tt := range []struct {
		size  time.Duration
		ahead time.Duration
		more  bool
	}{
		{
			size: small,
		},
		{
			size:  small,
			ahead: 10 * time.Second,
		},
		{
			size:  small,
			ahead: 25 * time.Second,
			more:  true,
		},
		{
			size:  small,
			ahead: 30 * time.Second,
			more:  true,
		},
		{
			size: usual,
		},
		{
			size:  usual,
			ahead: 25 * time.Second,
		},
		{
			size:  usual,
			ahead: 30 * time.Second,
		},
		{
			size:  large,
			ahead: 30 * time.Second,
		},
	} {
		t.Run(fmt.Sprintf("windows of %s and clocks up to %s ahead", tt.size, tt.ahead), func(t *testing.T) {
			limits := topologytest.Limits()
			limits.Windows.Size, limits.MaxPending, limits.MaxTombstones = tt.size, cutPending, cutPending
			rng := rand.New(rand.NewPCG(cutSeed, uint64(tt.ahead)))
			for range cutJournals {
				batches := newSkewedSender(rng, tt.ahead).journal(t)
				whole := windowsSince(t, &limits, batches, telemetrytest.Epoch().Add(-redFlushAhead))
				for range cutsPerJournal {
					rest := firstWindowsOf(batches[1+rng.IntN(len(batches)/4):], tt.size)
					requireNoShortWindow(t, whole, windowsSince(t, &limits, rest, rest[0].ReceivedAt), tt.more)
				}
			}
		})
	}
}

func firstWindowsOf(batches []batch.Batch, size time.Duration) []batch.Batch {
	enough := batches[0].ReceivedAt.Add(cutWindows*size + cutClosesIn)
	index := slices.IndexFunc(batches, func(received batch.Batch) bool {
		return received.ReceivedAt.After(enough)
	})
	if index < 0 {
		return batches
	}
	return batches[:index]
}

func requireNoShortWindow(t *testing.T, whole, afterTheCut map[time.Time]seriesCounts, mayHoldMore bool) {
	t.Helper()
	if len(afterTheCut) == 0 {
		t.Fatal("no window was stored after the cut")
	}
	for from, counts := range afterTheCut {
		if got, want := counts.requests(), whole[from].requests(); got < want {
			t.Errorf("the window at %s holds %d requests, the whole journal has %d", from.UTC().Format(time.TimeOnly),
				got, want)
		}
		if !mayHoldMore && !maps.Equal(whole[from], counts) {
			t.Errorf("the window at %s differs (-whole journal +after the cut):\n%s", from.UTC().Format(time.TimeOnly), cmp.Diff(whole[from], counts))
		}
	}
}

func observedOf(t *testing.T, snapshot *topology.Snapshot) (live, final red.WindowStats) {
	t.Helper()
	for i := range snapshot.Nodes {
		if snapshot.Nodes[i].ID == node("cart").ID {
			return snapshot.Nodes[i].Live, snapshot.Nodes[i].Final
		}
	}
	t.Fatal("the callee is not in the snapshot")
	return live, final
}

func TestAWindowShowsARateOnlyWhenItIsReadWhole(t *testing.T) {
	start := telemetrytest.Epoch()
	type observed struct {
		Requests   uint64
		Early, All time.Duration
	}
	tests := []struct {
		name string
		args topology.Continuity
		want observed
	}{
		{
			name: "nobody knows where the reading began",
			want: observed{
				Requests: 3,
			},
		},
		{
			name: "the reading began inside the window",
			args: topologytest.KnownSince(start.Add(1)),
			want: observed{
				Requests: 3,
			},
		},
		{
			name: "the reading began with the window",
			args: topologytest.KnownSince(start),
			want: observed{
				Requests: 3,
				Early:    9 * time.Second,
				All:      10 * time.Second,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := newTestBuilder(t, new(topologytest.Limits()))
			builder.Traffic.Continuity = tt.args
			calls := receivedAt(t, start.Add(9*time.Second), threeCallsOneFailed(t, start.Add(8*time.Second))...)
			builder.Apply(&calls)
			builder.Fire()
			early, _ := observedOf(t, builder.Snapshot())
			flush(builder, start)
			_, last := observedOf(t, builder.Snapshot())

			got := observed{
				Requests: min(early.Requests, last.Requests),
				Early:    early.Observed,
				All:      last.Observed,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("requests of the window and the time its panes observed (-want +got):\n%s", diff)
			}
			if rated := early.Rate() > 0 && last.Rate() > 0; rated != (tt.want.All > 0) {
				t.Errorf("rates %g and %g, want both only for a window read whole", early.Rate(), last.Rate())
			}
		})
	}
}

func fullGraph(t *testing.T, services ...string) (*topology.Builder, *topologytest.WindowLog, topology.Limits) {
	t.Helper()
	limits := topologytest.Limits()
	limits.MaxNodes = 2
	builder, log := loggedBuilder(t, &limits)
	at := telemetrytest.Epoch()
	for i, service := range services {
		sent := receivedAt(t, at, topologytest.TimedPair(t, uint64(i+1), "frontend", service, at, false)...)
		builder.Apply(&sent)
	}
	return builder, log, limits
}

func TestAFullGraphMarksItsWindows(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{
			name: "at its limit it refused nobody",
			args: []string{"cart", "cart"},
		},
		{
			name: "a third service was refused",
			args: []string{"cart", "payment"},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder, log, _ := fullGraph(t, tt.args...)
			flush(builder, telemetrytest.Epoch())

			if len(log.Windows) == 0 {
				t.Fatal("no window was closed")
			}
			for _, window := range log.Windows {
				if window.NodesFull != tt.want {
					t.Errorf("the window at %s is marked full: %t, want %t", window.From, window.NodesFull, tt.want)
				}
			}
		})
	}
}

func TestARaisedLimitMakesTheBoundaryUnknown(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		nodes int
		want  bool
	}{
		{
			name:  "raised over a graph that refused a service",
			args:  []string{"cart", "payment"},
			nodes: 3,
		},
		{
			name:  "the same limit",
			args:  []string{"cart", "payment"},
			nodes: 2,
			want:  true,
		},
		{
			name:  "raised over a graph that refused nobody",
			args:  []string{"cart"},
			nodes: 3,
			want:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder, _, limits := fullGraph(t, tt.args...)
			limits.MaxNodes = tt.nodes

			next, _ := restored(t, &limits, checkpointOf(t, builder), builder.Continuity())

			if got := next.Traffic.Continuity.Known(); got != tt.want {
				t.Errorf("the boundary is known: %t, want %t", got, tt.want)
			}
		})
	}
}

func TestARaisedLimitLeavesRoomSoItsWindowsAreNotMarked(t *testing.T) {
	builder, _, limits := fullGraph(t, "cart", "payment")
	limits.MaxNodes++
	next, log := restored(t, &limits, checkpointOf(t, builder), builder.Continuity())
	next.Traffic.Continuity = longKnown()

	flush(next, telemetrytest.Epoch())

	if len(log.Windows) == 0 {
		t.Fatal("no window was closed")
	}
	for _, window := range log.Windows {
		if window.NodesFull {
			t.Errorf("the window at %s is marked full, want room for one more service", window.From)
		}
	}
}

const (
	markSeed    = 21
	markLives   = 20
	markExports = 400
	markLatest  = 300 * time.Second
	markOutage  = 40 * time.Second
	markSpacing = 4 * time.Second
)

func journalWithLateSpansAndAnOutage(t *testing.T, rng *rand.Rand) journal {
	t.Helper()
	j := journal{
		limits: topologytest.Limits(),
		fires:  make([]bool, markExports),
		looks:  make([]bool, markExports),
	}
	at := telemetrytest.Epoch()
	for trace := range uint64(markExports) {
		at = at.Add(rng.N(markSpacing))
		if trace%100 == 99 {
			at = at.Add(markOutage)
		}
		service, end := []string{"cart", "payment"}[rng.IntN(2)], at
		if rng.IntN(20) == 0 {
			end = at.Add(-rng.N(markLatest))
		}
		j.batches = append(j.batches, receivedAt(t, at, topologytest.TimedPair(t, trace+1, "frontend", service, end, false)...))
	}
	return j
}

func TestTheSameJournalGivesTheSameMarks(t *testing.T) {
	rng := rand.New(rand.NewPCG(markSeed, markSeed))
	for life := range markLives {
		j := journalWithLateSpansAndAnOutage(t, rng)
		whole, wholeLog := loggedBuilder(t, &j.limits)
		want := j.replay(t, whole, wholeLog, 0, len(j.batches))
		killAt := 1 + rng.IntN(len(j.batches)-1)
		first, firstLog := loggedBuilder(t, &j.limits)
		before := j.replay(t, first, firstLog, 0, killAt)

		second, secondLog := restored(t, &j.limits, checkpointOf(t, first), first.Continuity())
		after := j.replay(t, second, secondLog, killAt, len(j.batches))

		if len(want.Late) == 0 || !slices.ContainsFunc(want.Windows, silentWindow) {
			t.Fatalf("life %d has no late span or no pause", life)
		}
		if diff := cmp.Diff(want.Late, slices.Concat(before.Late, after.Late)); diff != "" {
			t.Fatalf("life %d, killed after %d: the late spans differ (-one life +two lives):\n%s", life, killAt, diff)
		}
		if diff := cmp.Diff(want.Windows, slices.Concat(before.Windows, after.Windows)); diff != "" {
			t.Fatalf("life %d, killed after %d: the windows differ (-one life +two lives):\n%s", life, killAt, diff)
		}
	}
}

func silentWindow(window topologytest.LoggedWindow) bool {
	return window.Silent != (topology.Pause{})
}

func TestABoundTakenFromTheClockOfTheJournalSurvivesARestart(t *testing.T) {
	limits := topologytest.Limits()
	builder := newTestBuilder(t, &limits)
	received := receivedAt(t, telemetrytest.At(40), topologytest.TimedPair(t, 1, "frontend", "cart", telemetrytest.At(39), false)...)
	received.StampedAt = telemetrytest.At(100)
	builder.Follow(&received, false)
	builder.Apply(&received)

	next, _ := restored(t, &limits, checkpointOf(t, builder), builder.Continuity())

	want := topology.Continuity{
		Since: telemetrytest.At(100),
		Heard: telemetrytest.At(40),
	}
	if diff := cmp.Diff(want, next.Continuity()); diff != "" {
		t.Errorf("continuity of the next life (-want +got):\n%s", diff)
	}
}

func TestTheContinuityIsACopy(t *testing.T) {
	builder := newTestBuilder(t, new(topologytest.Limits()))
	start := telemetrytest.Epoch()
	for _, second := range []int{0, 60, 100, 120} {
		builder.Follow(topologytest.Export(telemetrytest.At(second)), true)
	}
	saved := builder.Continuity()

	builder.Follow(topologytest.Export(telemetrytest.At(150)), true)

	want := topology.Continuity{
		Since: start,
		Heard: start.Add(120 * time.Second),
		Pauses: []topology.Pause{
			{
				From:  start,
				Until: start.Add(60 * time.Second),
			},
			{
				From:  start.Add(60 * time.Second),
				Until: start.Add(100 * time.Second),
			},
			{
				From:  start.Add(100 * time.Second),
				Until: start.Add(120 * time.Second),
			},
		},
	}
	if diff := cmp.Diff(want, saved); diff != "" {
		t.Errorf("the saved continuity changed with the next record (-want +got):\n%s", diff)
	}
}
