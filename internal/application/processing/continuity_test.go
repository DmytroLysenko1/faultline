package processing_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	windowSeconds    = 10
	heartbeatEvery   = 35
	spanBeforeExport = time.Millisecond
	slowService      = "slow"
	mostServices     = 8
	mostSpansAtOnce  = 1000
)

func fewServices() topology.Limits {
	limits := processingtest.Limits()
	limits.MaxNodes, limits.MaxEdges = mostServices, mostServices
	limits.MaxPending, limits.MaxTombstones = mostSpansAtOnce, mostSpansAtOnce
	return limits
}

type entry struct {
	at      time.Duration
	ages    []time.Duration
	service string
	lost    bool
	skipped uint64
	behind  time.Duration
}

func (e *entry) times() batch.Times {
	stamped := telemetrytest.Epoch().Add(e.at)
	written := stamped.Add(-e.behind)
	return batch.Times{
		ReceivedAt: written,
		StampedAt:  stamped,
		WrittenAt:  written,
	}
}

func seconds(count float64) time.Duration {
	return time.Duration(count * float64(time.Second))
}

func secondOf(at time.Time) int {
	return int(math.Floor(at.Sub(telemetrytest.Epoch()).Seconds()))
}

func (e *entry) heartbeat() bool {
	return len(e.ages) == 0
}

func (e *entry) ends() []time.Time {
	ends := make([]time.Time, len(e.ages))
	for i, age := range e.ages {
		ends[i] = telemetrytest.Epoch().Add(e.at - spanBeforeExport - age)
	}
	return ends
}

func (e *entry) batch(t *testing.T, trace uint64) batch.Batch {
	t.Helper()
	times := e.times()
	if e.heartbeat() {
		return batch.Heartbeat(times)
	}
	made := batch.Batch{}
	for i, end := range e.ends() {
		one := processingtest.TimedCalls(t, trace+uint64(i), 1, processingtest.Caller, e.service, end)
		made.Spans = append(made.Spans, one.Spans...)
	}
	created, err := batch.New(made.Spans, times.ReceivedAt)
	if err != nil {
		t.Fatalf("batch.New: %v", err)
	}
	created.Times = times
	return created
}

func exports(step, from, until int) []entry {
	var made []entry
	for second := from; second < until; second += step {
		made = append(made, entry{
			at:      time.Duration(second) * time.Second,
			ages:    []time.Duration{0},
			service: processingtest.Callee,
		})
	}
	return made
}

func heartbeats(from, until int) []entry {
	var made []entry
	for second := from; second < until; second += heartbeatEvery {
		made = append(made, entry{
			at: time.Duration(second) * time.Second,
		})
	}
	return made
}

func afterAGap(journal []entry) []entry {
	journal[0].skipped = 118
	return journal
}

func kept(sent []entry, until time.Duration) []entry {
	var journal []entry
	last := sent[0].at
	for _, one := range append(slices.Clone(sent), entry{
		at:   until,
		lost: true,
	}) {
		if one.lost && one.at != until {
			continue
		}
		for beat := last + heartbeatEvery*time.Second; beat < one.at; beat += heartbeatEvery * time.Second {
			journal = append(journal, entry{
				at: beat,
			})
		}
		if !one.lost {
			journal, last = append(journal, one), one.at
		}
	}
	return journal
}

type processed struct {
	topologytest.WindowLog
	builder  *topology.Builder
	sequence uint64
	store    *processingtest.CheckpointStore
}

func (p *processed) deliveries(t *testing.T, journal []entry) [][]processing.Delivery {
	t.Helper()
	iterations := make([][]processing.Delivery, 0, len(journal))
	for _, one := range journal {
		p.sequence += 1 + one.skipped
		position := processing.Position{
			Partition: partition,
			Sequence:  p.sequence,
		}
		made := one.batch(t, p.sequence*uint64(1+len(one.ages)))
		iterations = append(iterations, []processing.Delivery{processingtest.NewDeliveryAt(made, position)})
	}
	return iterations
}

func (p *processed) resume(t *testing.T) processing.Resumed {
	t.Helper()
	resumed, err := processing.Resume(t.Context(), p.store, processing.ResumeRequest{
		Partition: partition,
		Limits:    new(fewServices()),
		StartedAt: telemetrytest.Epoch(),
		Options:   []topology.Option{topology.WithWindowSink(p), topology.WithIncompleteSink(p)},
	})
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	p.builder = resumed.Builder
	return resumed
}

func (p *processed) pipeline(t *testing.T, resumed *processing.Resumed, journal []entry) *processing.Pipeline {
	t.Helper()
	pipeline, err := processing.NewPipeline(processingtest.NewIterationFeed(p.deliveries(t, journal)...), resumed.Builder,
		&lastPublisher{}, p.store, &clocktest.Stepping{
			At:   telemetrytest.Epoch(),
			Step: receiveStep,
		},
		processing.Cadence{
			FirePeriod:         neverFire,
			MaxHeldBytes:       publishEach,
			CheckpointInterval: neverFire,
		})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	pipeline.ContinueFrom(resumed)
	return pipeline
}

func (p *processed) live(t *testing.T, journal []entry) {
	t.Helper()
	resumed := p.resume(t)
	p.store = processingtest.NewCheckpointStore(t, nil)
	if err := p.pipeline(t, &resumed, journal).Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func processLives(t *testing.T, lives ...[]entry) *processed {
	t.Helper()
	seen := &processed{
		store: processingtest.NewCheckpointStore(t, nil),
	}
	for _, journal := range lives {
		seen.live(t, journal)
	}
	return seen
}

func (p *processed) at(second int) (topologytest.LoggedWindow, bool) {
	index := slices.IndexFunc(p.Windows, func(window topologytest.LoggedWindow) bool {
		return !telemetrytest.At(second).Before(window.From) && telemetrytest.At(second).Before(window.To)
	})
	if index < 0 {
		return topologytest.LoggedWindow{}, false
	}
	return p.Windows[index], true
}

func (p *processed) uncovered() uint64 {
	return p.builder.Snapshot().TrafficStats.Uncovered
}

func (p *processed) missing(from, until int) []int {
	var absent []int
	for second := from; second < until; second += windowSeconds {
		if _, stored := p.at(second); !stored {
			absent = append(absent, second)
		}
	}
	return absent
}

func (p *processed) silent(from, until int) []int {
	var named []int
	for second := from; second < until; second += windowSeconds {
		if window, stored := p.at(second); stored && window.Silent != (topology.Pause{}) {
			named = append(named, second)
		}
	}
	return named
}

func (p *processed) late(service string, from, until int) []int {
	var named []int
	for second := from; second < until; second += windowSeconds {
		if p.lateIn(service, telemetrytest.At(second), telemetrytest.At(second+windowSeconds)) {
			named = append(named, second)
		}
	}
	return named
}

func (p *processed) lateIn(service string, from, until time.Time) bool {
	return slices.ContainsFunc(p.Late, func(late topologytest.LoggedLateness) bool {
		return late.Service.Name == service && late.Lateness.Window.Start.Before(until) && late.Lateness.Until.After(from)
	})
}

func stepsOf(from, until int) []int {
	var steps []int
	for second := from; second < until; second += windowSeconds {
		steps = append(steps, second)
	}
	return steps
}

func requireSteps(t *testing.T, what string, want, got []int) {
	t.Helper()
	if diff := gocmp.Diff(want, got, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("%s (-want +got):\n%s", what, diff)
	}
}

func TestAGapMovesTheBoundary(t *testing.T) {
	seen := processLives(t, slices.Concat(exports(5, 1000, 1400), afterAGap(exports(5, 1400, 1800))))

	requireSteps(t, "windows with no data", stepsOf(1330, 1440), seen.missing(1040, 1730))
	if got := seen.uncovered(); got != 22 {
		t.Errorf("got %d windows counted as not covered, want 11 before the first bound and 11 around the gap", got)
	}
}

func TestTheClockOfAWriterDoesNotMoveTheBoundaryBack(t *testing.T) {
	for _, behind := range []int{0, 20, 30, 35, 45, 60, 90} {
		t.Run(fmt.Sprintf("%d s behind", behind), func(t *testing.T) {
			lost := exports(1, 1000, 1001)
			slow := exports(1, 1001, 1002)
			slow[0].behind = seconds(float64(behind))
			slow[0].ages[0] = slow[0].behind
			rest := exports(5, 1005, 1300)
			whole := processLives(t, slices.Concat(exports(5, 700, 1000), lost, slow, rest))
			cut := processLives(t, afterAGap(slices.Concat(slow, rest)))

			if first := secondOf(cut.Windows[0].From); first != 1040 {
				t.Errorf("the first stored window starts at %d, want 1040", first)
			}
			for i := range cut.Windows {
				window := &cut.Windows[i]
				full, _ := whole.at(secondOf(window.From))
				if got, want := window.ServedBy(processingtest.Callee), full.ServedBy(processingtest.Callee); got != want {
					t.Errorf("the window at %d holds %d requests, the whole journal has %d", secondOf(window.From), got, want)
				}
			}
		})
	}
}

func TestAFreshStateStartsWithAnUnknownBoundary(t *testing.T) {
	seen := processLives(t, slices.Concat(heartbeats(800, 1000), exports(5, 1000, 1400)))

	if len(seen.Windows) == 0 {
		t.Fatal("no window was stored after the boundary")
	}
	if first := secondOf(seen.Windows[0].From); first != 1040 {
		t.Errorf("the first stored window starts at %d, want 1040", first)
	}
}

func TestRecordsLeftOutBeforeAFirstStartDoNotMoveItsBoundary(t *testing.T) {
	tests := []struct {
		name string
		args []entry
	}{
		{
			name: "data first",
			args: exports(60, 1000, 1600),
		},
		{
			name: "heartbeats first",
			args: slices.Concat(heartbeats(800, 1000), exports(60, 1000, 1600)),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			whole := processLives(t, tt.args)
			cut := processLives(t, afterAGap(slices.Clone(tt.args)))

			if first := secondOf(cut.Windows[0].From); first != 1040 {
				t.Errorf("the first stored window starts at %d, want 1040", first)
			}
			if diff := gocmp.Diff(whole.Windows, cut.Windows); diff != "" {
				t.Errorf("windows of a journal read from its first record and from a later one (-whole +cut):\n%s", diff)
			}
			if got, want := cut.uncovered(), whole.uncovered(); got != want {
				t.Errorf("got %d windows counted as not covered, want %d", got, want)
			}
		})
	}
}

func TestABoundaryOfTheLifeBeforeIsNotWorkToSecure(t *testing.T) {
	seen := processLives(t, exports(5, 1000, 1100))
	resumed := seen.resume(t)
	secured := processing.CheckpointStats{
		AppliedThrough: 20,
	}

	idle := seen.pipeline(t, &resumed, nil)
	if diff := gocmp.Diff(secured, idle.CheckpointStats()); diff != "" {
		t.Errorf("stats before the first record (-want +got):\n%s", diff)
	}
	if err := idle.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if diff := gocmp.Diff(secured, idle.CheckpointStats()); diff != "" {
		t.Errorf("stats of a life without a record (-want +got):\n%s", diff)
	}
	if got := committedThrough(seen.store); !slices.Equal(got, []uint64{20}) {
		t.Errorf("checkpoints through %v, want only the one of the life before, through 20", got)
	}
	if got, want := seen.builder.Continuity().Since, telemetrytest.At(1000); !got.Equal(want) {
		t.Errorf("the life reads without a gap since %s, want %s", got, want)
	}
}

func TestAHeartbeatNeverSettlesAnUnknownBoundary(t *testing.T) {
	seen := processLives(t, heartbeats(800, 2000))

	reached := seen.builder.Continuity()
	if len(seen.Windows) != 0 || reached.Known() {
		t.Errorf("got %d windows and a boundary at %s, want 0 windows and an unknown one", len(seen.Windows), reached.Since)
	}
}

func TestAPauseIsWrittenInItsOwnWindows(t *testing.T) {
	tests := []struct {
		name    string
		args    [][]entry
		from    int
		until   int
		silent  []int
		missing []int
	}{
		{
			name:   "ended",
			args:   [][]entry{slices.Concat(exports(5, 1000, 1400), heartbeats(1430, 5000), exports(5, 5000, 5400))},
			from:   1100,
			until:  5300,
			silent: stepsOf(1330, 5040),
		},
		{
			name:   "going on",
			args:   [][]entry{slices.Concat(exports(5, 1000, 1400), heartbeats(1430, 2000))},
			from:   1100,
			until:  1930,
			silent: stepsOf(1330, 1930),
		},
		{
			name: "ends with a gap",
			args: [][]entry{
				slices.Concat(exports(5, 1000, 1400), heartbeats(1430, 2000), afterAGap(exports(5, 2000, 2400))),
			},
			from:    1100,
			until:   2300,
			silent:  stepsOf(1330, 1930),
			missing: stepsOf(1930, 2040),
		},
		{
			name: "ends after a gap that a heartbeat found",
			args: [][]entry{
				slices.Concat(exports(5, 1000, 1400), heartbeats(1430, 1440), afterAGap(heartbeats(1465, 1470)),
					exports(5, 1475, 1700)),
			},
			from:    1100,
			until:   1600,
			silent:  slices.Concat(stepsOf(1330, 1370), stepsOf(1500, 1510)),
			missing: stepsOf(1370, 1500),
		},
		{
			name: "after a growth of the traffic",
			args: [][]entry{slices.Concat(exports(60, 1000, 4600), exports(1, 4600, 5400), heartbeats(5430, 5700),
				exports(1, 5700, 6000))},
			from:   4700,
			until:  5900,
			silent: stepsOf(5330, 5740),
		},
		{
			name:   "after the first export of a life",
			args:   [][]entry{slices.Concat(exports(5, 1000, 1005), heartbeats(1035, 1600), exports(5, 1600, 1900))},
			from:   1040,
			until:  1800,
			silent: stepsOf(1040, 1640),
		},
		{
			name:   "a second one in a row",
			args:   [][]entry{slices.Concat(exports(5, 1000, 1300), exports(5, 1420, 1600), exports(5, 1720, 2000))},
			from:   1100,
			until:  1900,
			silent: slices.Concat(stepsOf(1230, 1460), stepsOf(1530, 1760)),
		},
		{
			name: "a restart inside",
			args: [][]entry{
				slices.Concat(exports(5, 1000, 1400), heartbeats(1430, 1700)),
				slices.Concat(heartbeats(1720, 1900), exports(5, 1900, 2300)),
			},
			from:   1100,
			until:  2200,
			silent: stepsOf(1330, 1940),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seen := processLives(t, tt.args...)

			requireSteps(t, "windows with the pause", tt.silent, seen.silent(tt.from, tt.until))
			requireSteps(t, "windows with no data", tt.missing, seen.missing(tt.from, tt.until))
		})
	}
}

func TestAHeartbeatIsNoExport(t *testing.T) {
	seen := processLives(t,
		slices.Concat(exports(5, 1000, 1400), heartbeats(1405, 1500)),
		slices.Concat(heartbeats(1505, 5000), exports(5, 5000, 5400)))

	requireSteps(t, "windows with the pause", stepsOf(1340, 5040), seen.silent(1100, 5300))
	requireSteps(t, "windows with no data", nil, seen.missing(1100, 5300))
	window, _ := seen.at(3000)
	want := topology.Pause{
		From: telemetrytest.At(1395),
	}
	if diff := gocmp.Diff(want, window.Silent); diff != "" {
		t.Errorf("the pause of the window at 3000 (-want +got):\n%s", diff)
	}
}

func meetsAPause(journal []entry, window *topologytest.LoggedWindow) bool {
	limits := fewServices()
	for i, next := range journal[1:] {
		from, until := telemetrytest.Epoch().Add(journal[i].at), telemetrytest.Epoch().Add(next.at)
		open := !limits.Windows.OldestAccepted(limits.Windows.WatermarkAt(from)).After(window.To)
		cut := limits.TrafficLimits().CompleteFrom(until).After(window.From)
		if open && cut && until.Sub(from) >= topology.ShortestPause {
			return true
		}
	}
	return false
}

func TestAWindowCarriesExactlyThePausesItMet(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 7))
	for _, spacing := range []float64{1, 5, 15, 30, 120} {
		var journal []entry
		at := seconds(1000)
		for range 600 {
			at += seconds(-spacing * math.Log(1-random.Float64())).Truncate(time.Second)
			journal = append(journal, entry{
				at:      at,
				ages:    []time.Duration{0},
				service: processingtest.Callee,
			})
		}

		seen := processLives(t, journal)

		if len(seen.Windows) == 0 {
			t.Fatalf("exports %g s apart closed no window", spacing)
		}
		for i := range seen.Windows {
			window := &seen.Windows[i]
			if got, want := window.Silent != (topology.Pause{}), meetsAPause(journal, window); got != want {
				t.Errorf("exports %g s apart: the window %d–%d names a pause: %t, want %t", spacing,
					secondOf(window.From), secondOf(window.To), got, want)
			}
		}
	}
}

type outage struct {
	from  float64
	until float64
}

func sentThrough(pace, until float64, ages []time.Duration, outages ...outage) []entry {
	var sent []entry
	for at := 1000.0; at < until; at += pace {
		one := entry{
			at:      seconds(at),
			ages:    ages,
			service: processingtest.Callee,
		}
		one.lost = slices.ContainsFunc(outages, func(cut outage) bool {
			return cut.from <= at && at < cut.until
		})
		sent = append(sent, one)
	}
	return sent
}

func sentPerWindow(sent []entry) map[int]uint64 {
	counted := map[int]uint64{}
	for _, one := range sent {
		for _, end := range one.ends() {
			counted[secondOf(end)/windowSeconds*windowSeconds]++
		}
	}
	return counted
}

func (p *processed) shortWindows(sent []entry) (named, unnamed []int) {
	truth := sentPerWindow(sent)
	for i := range p.Windows {
		window := &p.Windows[i]
		want := uint64(0)
		for second := secondOf(window.From); second < secondOf(window.To); second += windowSeconds {
			want += truth[second]
		}
		if window.ServedBy(processingtest.Callee) >= want {
			continue
		}
		if window.Silent == (topology.Pause{}) && !p.lateIn(processingtest.Callee, window.From, window.To) {
			unnamed = append(unnamed, secondOf(window.From))
			continue
		}
		named = append(named, secondOf(window.From))
	}
	return named, unnamed
}

func requireEveryShortWindowNamed(t *testing.T, sent []entry, until float64) {
	t.Helper()
	seen := processLives(t, kept(sent, seconds(until)))
	named, unnamed := seen.shortWindows(sent)
	if len(named) == 0 {
		t.Fatal("the outage left no short window")
	}
	requireSteps(t, "short windows without a word", nil, unnamed)
}

func TestAnOutageIsNamedWhateverTheClocks(t *testing.T) {
	t.Run("ahead", func(t *testing.T) {
		for _, ahead := range []float64{0, .5, 1, 5, 20, 30} {
			for end := 1435.7; end < 1445; end += 3 {
				sent := sentThrough(.5, 1700, []time.Duration{-seconds(ahead)}, outage{
					from:  end - 40,
					until: end,
				})
				requireEveryShortWindowNamed(t, sent, 1700)
			}
		}
	})
	t.Run("old spans", func(t *testing.T) {
		for _, age := range []float64{1, 45, 60, 75, 90, 120, 300, 900} {
			for size := 16.0; size < 36; size += 6 {
				sent := sentThrough(1, 3200, []time.Duration{seconds(age)}, outage{
					from:  2200,
					until: 2200 + size,
				},
					outage{
						from:  2500,
						until: 2505 + size,
					})
				requireEveryShortWindowNamed(t, sent, 3200)
			}
		}
	})
}

func TestLateSpansLostInAnOutageAreMarked(t *testing.T) {
	for _, tt := range []struct {
		age  float64
		size float64
	}{{58, 40}, {65, 40}, {75, 40}, {90, 20}, {120, 40}, {300, 300}, {590, 40}, {650, 40}} {
		for start := 2000.0; start < 2010; start += 3 {
			sent := sentThrough(1, 3200, []time.Duration{0, seconds(tt.age)}, outage{
				from:  start,
				until: start + tt.size,
			})
			requireEveryShortWindowNamed(t, sent, 3200)
		}
	}
}

func TestAnOldSpanMarksOnlyTheServiceItNames(t *testing.T) {
	journal := exports(1, 1000, 5000)
	for _, second := range []int{2000, 2600, 3200, 3800} {
		journal[second-1000].ages, journal[second-1000].service = []time.Duration{10 * time.Minute}, slowService
	}

	seen := processLives(t, journal)

	requireSteps(t, "windows of the attacked service", stepsOf(1390, 3810), seen.late(slowService, 1300, 4000))
	requireSteps(t, "windows of its neighbour", nil, seen.late(processingtest.Callee, 1000, 5000))
	requireSteps(t, "windows of the caller", nil, seen.late(processingtest.Caller, 1000, 5000))
	if len(seen.Late) != 4 {
		t.Errorf("got %d notes, want one for each of the 4 old spans", len(seen.Late))
	}
}
