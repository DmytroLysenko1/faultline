package topology_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
)

const (
	oracleRounds        = 8
	oraclePending       = 10
	leastStrangers      = 4
	extraStrangers      = 8
	rareEdgeSteps       = 8_000
	evictedRounds       = 8
	oracleSteps         = 3000
	oracleTTL           = 10 * time.Second
	oracleTombstoneTTL  = 15 * time.Second
	longestSteadyPeriod = 250 * time.Second
	longestOracleStep   = 12
	shortestHole        = 50
	detectionTime       = clock.LongestStep + longestOracleStep*time.Second
)

type faults struct {
	holes     bool
	pauses    bool
	failures  bool
	evictions bool
	restarts  bool
	version1  bool
	hangs     bool
	clockBack bool
}

type tally struct {
	sync.Mutex
	statuses map[graph.Status]int
	counts   map[string]int
}

func newTally() *tally {
	return &tally{
		statuses: map[graph.Status]int{},
		counts:   map[string]int{},
	}
}

func (c *tally) add(statuses map[graph.Status]int, counts map[string]int) {
	c.Lock()
	defer c.Unlock()
	for status, count := range statuses {
		c.statuses[status] += count
	}
	for name, count := range counts {
		c.counts[name] += count
	}
}

func (c *tally) wantEvery(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if c.counts[name] == 0 {
			t.Errorf("no %s in the scenarios: %v", name, c.counts)
		}
	}
}

type outage struct {
	until time.Time
}

func (o *outage) over(now time.Time) bool {
	return !now.Before(o.until)
}

func (o *outage) mayBegin(rng *rand.Rand, now time.Time, oneIn int, length func() time.Duration) {
	if now.After(o.until) && rng.IntN(oneIn) == 0 {
		o.until = now.Add(length())
	}
}

type liveEdge struct {
	*ageing
	rng        *rand.Rand
	faults     faults
	period     time.Duration
	poisson    bool
	next       time.Time
	calls      []time.Time
	shop       outage
	pay        outage
	hang       outage
	hanging    []span.Span
	late       []span.Span
	clockError time.Duration
	seen       map[string]int
}

func newLiveEdge(t *testing.T, round int, injected faults) *liveEdge {
	t.Helper()
	limits := topologytest.Limits()
	limits.PairingTTL, limits.TombstoneTTL = oracleTTL, oracleTombstoneTTL
	limits.MaxPending = oraclePending
	rng := rand.New(rand.NewPCG(uint64(round), 41))
	period := seconds(20 + rng.IntN(1400))
	if round%2 == 0 {
		period = seconds(20 + rng.IntN(231))
	}
	a := &ageing{
		Ageing: topologytest.NewAgeing(t, limits),
		t:      t,
	}
	if injected.version1 {
		a = upgraded(t)
	}
	return &liveEdge{
		ageing:  a,
		rng:     rng,
		faults:  injected,
		period:  period,
		poisson: round%4 >= 2,
		next:    a.Now,
		seen:    map[string]int{},
	}
}

func (e *liveEdge) steady() bool {
	return !e.poisson && e.period <= longestSteadyPeriod
}

func (e *liveEdge) happens(injected bool, oneIn int) bool {
	return injected && e.rng.IntN(oneIn) == 0
}

func (e *liveEdge) call() {
	e.calls = append(e.calls, e.next)
	gap := e.period
	if e.poisson {
		gap = time.Duration(e.rng.ExpFloat64() * float64(e.period))
	}
	e.next = e.next.Add(gap)
}

func (e *liveEdge) step() {
	paused := e.move()
	called := false
	for !e.next.After(e.Now) {
		e.call()
		called = true
	}
	if !paused && e.happens(e.faults.clockBack, 80) {
		e.clockError += seconds(e.rng.IntN(3600))
	}
	spans := e.spans(called)
	if e.faults.evictions {
		spans = append(spans, e.strangersWait(leastStrangers+e.rng.IntN(extraStrangers))...)
	}
	e.receiveWithClockError(spans)
	if e.happens(e.faults.restarts, 50) {
		e.Restart()
	}
}

func (e *liveEdge) move() (paused bool) {
	step := seconds(1 + e.rng.IntN(longestOracleStep))
	if e.happens(e.faults.pauses, 80) {
		step, paused = seconds(36+e.rng.IntN(1200)), true
		for e.next.Before(e.Now.Add(step - time.Second)) {
			e.call()
			e.seen["calls inside a pause"]++
		}
	}
	e.Now = e.Now.Add(step)
	return paused
}

func (e *liveEdge) receiveWithClockError(spans []span.Span) {
	now := e.Now
	e.setBack(e.clockError)
	e.Receive(spans...)
	e.Now = now
}

func (e *liveEdge) spans(called bool) []span.Span {
	e.beginOutages()
	shop, pay, hung := e.shop.over(e.Now), e.pay.over(e.Now), !e.hang.over(e.Now)
	spans := append(e.others(), e.late...)
	e.late = nil
	if shop {
		spans = append(spans, e.Heard("shop")...)
	}
	if hung {
		if called {
			e.seen["hanging calls"]++
			e.hanging = append(e.hanging, e.Pair("shop", "pay")...)
		}
		return spans
	}
	if pay {
		spans = append(spans, e.Heard("pay")...)
	}
	spans = append(spans, e.answeredAfterTheHang(shop && pay)...)
	if called {
		spans = append(spans, e.pairThrough(shop, pay)...)
	}
	return spans
}

func (e *liveEdge) beginOutages() {
	if e.faults.holes {
		hole := func() time.Duration {
			return seconds(shortestHole + e.rng.IntN(900)*e.rng.IntN(2) + e.rng.IntN(60))
		}
		e.shop.mayBegin(e.rng, e.Now, 60, hole)
		e.pay.mayBegin(e.rng, e.Now, 60, hole)
	}
	if e.faults.hangs {
		e.hang.mayBegin(e.rng, e.Now, 80, func() time.Duration {
			return seconds(60 + e.rng.IntN(1800))
		})
	}
}

func (e *liveEdge) answeredAfterTheHang(bothUp bool) []span.Span {
	answered := e.hanging
	e.hanging = nil
	if !bothUp || e.rng.IntN(3) == 0 {
		return nil
	}
	return answered
}

func (e *liveEdge) pairThrough(shop, pay bool) []span.Span {
	failed := e.happens(e.faults.failures, 3)
	pair := topologytest.TimedPair(e.t, e.NextTrace(), "shop", "pay", e.Now, failed)
	pair[0].Failed = failed
	if shop && pay {
		return e.sometimesLate(pair)
	}
	e.seen["calls with a lost half"]++
	switch {
	case shop:
		return pair[:1]
	case pay:
		return pair[1:]
	default:
		return nil
	}
}

func (e *liveEdge) sometimesLate(pair []span.Span) []span.Span {
	if e.rng.IntN(3) != 0 {
		return pair
	}
	first := e.rng.IntN(2)
	e.late = append(e.late, pair[1-first])
	return pair[first : first+1]
}

func (e *liveEdge) calledWithinTheWindow() bool {
	return slices.ContainsFunc(e.calls, func(at time.Time) bool {
		age := e.Now.Sub(at)
		return age > detectionTime && age <= clock.ActiveFor
	})
}

func (e *liveEdge) wrong(status graph.Status) bool {
	switch status {
	case graph.Hidden:
		return true
	case graph.Unconfirmed:
		return !e.faults.failures
	case graph.Inactive:
		return e.steady() || e.calledWithinTheWindow()
	default:
		return false
	}
}

func (e *liveEdge) run() map[graph.Status]int {
	statuses := map[graph.Status]int{}
	if !e.faults.version1 {
		e.Receive(e.called()...)
	}
	for step := range oracleSteps {
		e.step()
		e.calls = slices.DeleteFunc(e.calls, func(at time.Time) bool {
			return e.Now.Sub(at) > clock.ActiveFor
		})
		status := e.status()
		statuses[status]++
		if e.wrong(status) {
			e.t.Fatalf("step %d: a call every %v (poisson %v), recent calls %v, now %v: status %d, clock %+v, evidence %+v",
				step, e.period, e.poisson, e.calls, e.Now, status, e.Builder.Graph.Observed, e.Builder.Graph.Evidence)
		}
	}
	if e.Builder.Matcher.Stats.EvictedCaller > 0 {
		e.seen["evicted halves"]++
	}
	return statuses
}

func inParallel(t *testing.T, rounds int, run func(t *testing.T, round int)) {
	t.Helper()
	t.Run("rounds", func(t *testing.T) {
		for round := range rounds {
			t.Run(fmt.Sprint(round), func(t *testing.T) {
				t.Parallel()
				run(t, round)
			})
		}
	})
}

func TestTheOracleNeverSeesALiveEdgeInactive(t *testing.T) {
	for name, tt := range map[string]struct {
		faults faults
		want   []string
	}{
		"holes": {
			faults: faults{
				holes: true,
			},
			want: []string{
				"calls with a lost half",
			},
		},
		"pauses": {
			faults: faults{
				pauses: true,
			},
			want: []string{
				"calls inside a pause",
			},
		},
		"failures": {
			faults: faults{
				holes:    true,
				failures: true,
			},
			want: []string{
				"calls with a lost half",
			},
		},
		"evictions": {
			faults: faults{
				evictions: true,
				holes:     true,
			},
			want: []string{
				"calls with a lost half",
				"evicted halves",
			},
		},
		"hangs": {
			faults: faults{
				hangs:    true,
				restarts: true,
			},
			want: []string{
				"hanging calls",
			},
		},
		"clock-back": {
			faults: faults{
				clockBack: true,
				pauses:    true,
				holes:     true,
				restarts:  true,
			},
			want: []string{
				"calls with a lost half",
				"calls inside a pause",
			},
		},
		"version-1": {
			faults: faults{
				version1: true,
				holes:    true,
				restarts: true,
			},
			want: []string{
				"calls with a lost half",
			},
		},
		"one-clock": {
			faults: faults{
				holes:     true,
				pauses:    true,
				failures:  true,
				evictions: true,
				restarts:  true,
				hangs:     true,
			},
			want: []string{
				"calls with a lost half",
				"calls inside a pause",
				"hanging calls",
				"evicted halves",
			},
		},
		"all": {
			faults: faults{
				holes:     true,
				pauses:    true,
				failures:  true,
				evictions: true,
				restarts:  true,
				version1:  true,
				hangs:     true,
				clockBack: true,
			},
			want: []string{
				"calls with a lost half",
				"calls inside a pause",
				"hanging calls",
				"evicted halves",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			total := newTally()
			inParallel(t, oracleRounds, func(t *testing.T, round int) {
				edge := newLiveEdge(t, round, tt.faults)
				total.add(edge.run(), edge.seen)
			})
			total.wantEvery(t, tt.want...)
			if total.statuses[graph.Active] == 0 || total.statuses[graph.Inactive] == 0 {
				t.Errorf("statuses %v, want active and inactive among them", total.statuses)
			}
		})
	}
}

func TestTheOracleNeverHidesACalledEdgeWhoseCallsAreEvicted(t *testing.T) {
	total := newTally()
	inParallel(t, evictedRounds, func(t *testing.T, round int) {
		o, rng := newOverloaded(t), rand.New(rand.NewPCG(uint64(round), 77))
		o.During(10*time.Minute, o.called)
		statuses := map[graph.Status]int{}
		for range 6 {
			calls := []func() []span.Span{
				o.calleeIsLate,
				o.callerIsLate,
			}[rng.IntN(2)]
			for step := range 60 + rng.IntN(3000) {
				o.During(batchEvery, calls)
				status := o.status()
				statuses[status]++
				if status != graph.Active && status != graph.Unknown {
					t.Fatalf("step %d at %v, called every 30s, every call is evicted: status %d", step, o.Now, status)
				}
			}
			o.Now = o.Now.Add(seconds(rng.IntN(3) * rng.IntN(1500)))
			o.During(time.Duration(rng.IntN(20))*time.Minute, o.called)
		}
		total.add(statuses, nil)
	})
	if total.statuses[graph.Active] == 0 || total.statuses[graph.Unknown] == 0 {
		t.Errorf("statuses %v, want active and unknown", total.statuses)
	}
}

type rareEdge struct {
	*ageing
	rng       *rand.Rand
	period    time.Duration
	next      time.Time
	calledAt  time.Time
	cleanFrom time.Time
	hidden    bool
	shop      outage
	pay       outage
	late      []span.Span
	lateUntil time.Time
	seen      map[string]int
}

func newRareEdge(t *testing.T, round int) *rareEdge {
	t.Helper()
	a, rng := ageingWaiting(t, 100, oracleTTL, oracleTombstoneTTL), rand.New(rand.NewPCG(uint64(round), 43))
	a.Receive(a.called()...)
	return &rareEdge{
		ageing:    a,
		rng:       rng,
		period:    time.Duration(1+rng.IntN(20)) * time.Hour,
		next:      a.Now,
		calledAt:  a.Now,
		cleanFrom: a.Now,
		seen:      map[string]int{},
	}
}

func (e *rareEdge) step() {
	if e.move() {
		e.cleanFrom = e.Now
	}
	spans := append(e.others(), e.heard()...)
	if e.lateUntil.Before(e.Now) {
		spans, e.late = append(spans, e.late...), nil
	}
	if e.calledSince() {
		spans = append(spans, e.call()...)
	}
	e.hidden = e.hidden || e.Now.Sub(e.cleanFrom) > day
	e.Receive(spans...)
	if e.rng.IntN(500) == 0 {
		e.Restart()
	}
}

func (e *rareEdge) move() (paused bool) {
	step, left := seconds(20+e.rng.IntN(16)), day-e.Now.Sub(e.cleanFrom)
	nearTheEnd := left >= 0 && left <= clock.LongestStep
	if e.rng.IntN(3000) == 0 || nearTheEnd && e.rng.IntN(3) == 0 {
		step, paused = seconds(36+e.rng.IntN(7200)), true
		e.seen["pauses"]++
	}
	e.Now = e.Now.Add(step)
	return paused
}

func (e *rareEdge) heard() []span.Span {
	hole := func() time.Duration {
		return seconds(e.rng.IntN(3600))
	}
	e.shop.mayBegin(e.rng, e.Now, 2000, hole)
	e.pay.mayBegin(e.rng, e.Now, 2000, hole)
	var spans []span.Span
	if e.shop.over(e.Now) {
		spans = append(spans, e.Heard("shop")...)
	}
	if e.pay.over(e.Now) {
		spans = append(spans, e.Heard("pay")...)
	}
	return spans
}

func (e *rareEdge) calledSince() (called bool) {
	for !e.next.After(e.Now) {
		e.calledAt, called = e.next, true
		gap := time.Duration(e.rng.ExpFloat64() * float64(e.period))
		e.next = e.next.Add(max(time.Second, gap))
	}
	return called
}

func (e *rareEdge) call() []span.Span {
	pair := e.Pair("shop", "pay")
	shop, pay := e.shop.over(e.Now), e.pay.over(e.Now)
	outcome := e.rng.IntN(4)
	if shop && pay && outcome > 1 {
		e.cleanFrom, e.hidden = e.Now, false
		return pair
	}
	e.seen["calls not seen"]++
	switch {
	case outcome == 0 || !shop && !pay:
		return nil
	case !shop:
		return pair[1:]
	case !pay:
		return pair[:1]
	}
	first := e.rng.IntN(2)
	e.late, e.lateUntil = pair[1-first:2-first], e.Now.Add(oracleTTL)
	return pair[first : first+1]
}

func TestTheOracleHidesAnEdgeExactlyAfterADayWithoutASeenCall(t *testing.T) {
	total := newTally()
	inParallel(t, 32, func(t *testing.T, round int) {
		edge := newRareEdge(t, round)
		for step := range rareEdgeSteps {
			edge.step()
			status := edge.status()
			if (status == graph.Hidden) != edge.hidden {
				t.Fatalf("step %d: a call every %v, the last at %v, no pause and no seen call since %v, now %v: status %d, want hidden %v",
					step, edge.period, edge.calledAt, edge.cleanFrom, edge.Now, status, edge.hidden)
			}
			if edge.hidden && edge.Now.Sub(edge.calledAt) <= day {
				edge.seen["hidden edges called within a day"]++
			}
		}
		total.add(nil, edge.seen)
	})
	total.wantEvery(t, "pauses", "calls not seen", "hidden edges called within a day")
}
