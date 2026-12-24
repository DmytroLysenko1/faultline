package topology_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
)

func ageingWaiting(t *testing.T, pending int, ttl, tombstoneTTL time.Duration) *ageing {
	t.Helper()
	limits := topologytest.Limits()
	limits.MaxPending, limits.PairingTTL, limits.TombstoneTTL = pending, ttl, tombstoneTTL
	return &ageing{
		Ageing: topologytest.NewAgeing(t, limits),
		t:      t,
	}
}

func repeated(count int, half func() span.Span) []span.Span {
	spans := make([]span.Span, 0, count)
	for range count {
		spans = append(spans, half())
	}
	return spans
}

func (a *ageing) strangersWait(count int) []span.Span {
	return repeated(count, func() span.Span {
		return a.Unanswered("api")
	})
}

func TestTheFullWaitingSetShowsADeadCalleeAsUnconfirmed(t *testing.T) {
	for name, tt := range map[string]struct {
		perSecond   int
		wantEvicted bool
	}{
		"99 waiting calls a second fit 1000 places for 10 s": {
			perSecond: 99,
		},
		"120 do not": {
			perSecond:   120,
			wantEvicted: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := ageingWaiting(t, 1000, 10*time.Second, 15*time.Second)
			a.During(time.Minute, a.called)
			a.DuringEvery(time.Second, 6*time.Minute, func() []span.Span {
				return a.with(repeated(tt.perSecond, func() span.Span {
					return a.Failed("shop")
				})...)
			})
			a.want("6m of failing calls", graph.Unconfirmed)
			if evicted := a.Builder.Matcher.Stats.EvictedCaller; (evicted > 0) != tt.wantEvicted {
				t.Errorf("%d calls evicted, want some: %v", evicted, tt.wantEvicted)
			}
		})
	}
}

func TestTheFullWaitingSetLosesALiveEdge(t *testing.T) {
	for perSecond, want := range map[int]graph.Status{
		150: graph.Active,
		300: graph.Unknown,
	} {
		t.Run(fmt.Sprintf("%d waiting calls a second", perSecond), func(t *testing.T) {
			a := ageingWaiting(t, 1000, 10*time.Second, 15*time.Second)
			a.During(time.Minute, a.called)
			var late [4][]span.Span
			second := 0
			a.DuringEvery(time.Second, 7*time.Minute, func() []span.Span {
				pair := a.Pair("shop", "pay")
				spans := append(a.with(pair[0]), late[second%len(late)]...)
				late[second%len(late)] = pair[1:]
				second++
				return append(spans, a.strangersWait(perSecond)...)
			})
			a.want("7m of an overload", want)
		})
	}
}

type overloaded struct {
	*ageing
	late    []span.Span
	batches int
}

func newOverloaded(t *testing.T) *overloaded {
	t.Helper()
	return &overloaded{
		ageing: ageingWaiting(t, 5, time.Minute, 2*time.Minute),
	}
}

func (o *overloaded) callWithALateHalf(late int) []span.Span {
	pair := o.Pair("shop", "pay")
	spans := slices.Concat(o.late, pair[1-late:2-late], o.strangersWait(10))
	o.late = pair[late : late+1]
	return spans
}

func (o *overloaded) calleeIsLate() []span.Span {
	return o.callWithALateHalf(1)
}

func (o *overloaded) callerIsLate() []span.Span {
	return o.callWithALateHalf(0)
}

func (o *overloaded) onlyTheCalleeIsEvicted() []span.Span {
	const callEvery = 6
	o.batches++
	switch o.batches % callEvery {
	case 0:
		pair := o.Pair("shop", "pay")
		o.late = pair[:1]
		return append(o.with(pair[1]), o.strangersWait(6)...)
	case 1:
		return o.with(o.late...)
	default:
		return o.idle()
	}
}

func (o *overloaded) evictedAt(service string) clock.Reading {
	return o.Builder.Graph.Evidence[o.Node(service).Handle].EvictedAt
}

func TestTheEvictedHalfOfTheCalleeAloneHoldsTheEdge(t *testing.T) {
	o := newOverloaded(t)
	o.During(10*time.Minute, o.called)
	o.During(25*time.Hour, o.onlyTheCalleeIsEvicted)
	if caller, callee := o.evictedAt("shop"), o.evictedAt("pay"); caller != 0 || callee == 0 {
		t.Fatalf("evicted: shop at %d, pay at %d, want only pay", caller, callee)
	}
	o.want("a call every 3m for 25h, only the half of pay is evicted", graph.Unknown)
}

func TestALiveEdgeOutOfAFullWaitingSetIsNeverHidden(t *testing.T) {
	for name, callsOf := range map[string]func(o *overloaded) func() []span.Span{
		"the half of the caller is evicted": func(o *overloaded) func() []span.Span {
			return o.calleeIsLate
		},
		"the halves of both are evicted": func(o *overloaded) func() []span.Span {
			return o.callerIsLate
		},
	} {
		t.Run(name, func(t *testing.T) {
			o := newOverloaded(t)
			o.During(10*time.Minute, o.called)
			calls := callsOf(o)
			o.During(5*time.Minute+batchEvery, calls)
			o.want("5m30s of a full set", graph.Unknown)
			o.During(day-5*time.Minute, calls)
			o.want("24h30s of a full set", graph.Unknown)
			o.During(day, calls)
			o.want("48h30s of a full set", graph.Unknown)
			o.During(batchEvery, o.called)
			o.want("the set has room again", graph.Active)
		})
	}
}

func TestTheEvictionHoldsTheEdgesOfItsServicesForADay(t *testing.T) {
	o := newOverloaded(t)
	o.During(batchEvery, func() []span.Span {
		return append(append(o.called(), o.Pair("shop", "old")...), o.Pair("blog", "wiki")...)
	})
	o.During(day+batchEvery, o.called)
	o.WantStatus("24h30s without a call, nothing evicted", "shop", "old", graph.Hidden)
	o.WantStatus("24h30s without a call, nothing evicted", "blog", "wiki", graph.Hidden)
	o.During(25*time.Hour, o.calleeIsLate)
	o.want("the calls of shop are evicted for 25h", graph.Unknown)
	o.WantStatus("the calls of shop are evicted for 25h", "shop", "old", graph.Unknown)
	o.WantStatus("the calls of shop are evicted for 25h", "blog", "wiki", graph.Hidden)
	o.During(6*time.Minute, o.idle)
	o.want("6m after the overload, both are heard, no calls", graph.Inactive)
	o.WantStatus("6m after the overload, old is silent", "shop", "old", graph.Unknown)
	o.During(day-6*time.Minute, o.idle)
	o.want("24h after the last eviction", graph.Inactive)
	o.WantStatus("24h after the last eviction, old is silent", "shop", "old", graph.Unknown)
	o.During(batchEvery, o.idle)
	o.want("24h30s after the last eviction", graph.Hidden)
	o.WantStatus("24h30s after the last eviction", "shop", "old", graph.Hidden)
}

func TestAPauseRestartsTheDayAfterTheLastEviction(t *testing.T) {
	o := newOverloaded(t)
	o.During(10*time.Minute, o.called)
	o.During(25*time.Hour, o.callerIsLate)
	o.During(20*time.Hour, o.idle)
	o.Now = o.Now.Add(time.Hour)
	o.During(10*time.Hour, o.idle)
	o.want("30h after the last eviction, a pause 10h ago", graph.Inactive)
	o.During(14*time.Hour+batchEvery, o.idle)
	o.want("24h after the pause", graph.Inactive)
	o.During(batchEvery, o.idle)
	o.want("24h30s after the pause", graph.Hidden)
}

func TestAHangingCalleeOfAnOverloadedCallerIsUnknown(t *testing.T) {
	o := newOverloaded(t)
	o.During(10*time.Minute, o.called)
	o.During(25*time.Hour, func() []span.Span {
		return append(o.Heard("shop"), repeated(10, func() span.Span {
			return o.Unanswered("shop")
		})...)
	})
	o.want("pay hangs for 25h, other calls of shop are evicted", graph.Unknown)
	o.During(6*time.Minute, o.callerOnly)
	o.want("pay hangs, the overload is over for 6m", graph.Unknown)
	o.During(day, o.callerOnly)
	o.want("pay hangs, 24h6m after the last eviction", graph.Hidden)
}

func TestTheThirdStatusAtTheLongestPairing(t *testing.T) {
	for _, tt := range []struct {
		ttl          time.Duration
		failingEvery time.Duration
		wantInactive time.Duration
	}{
		{
			ttl:          10 * time.Second,
			failingEvery: 4 * time.Minute,
		},
		{
			ttl:          4 * time.Minute,
			failingEvery: 30 * time.Second,
		},
		{
			ttl:          4 * time.Minute,
			failingEvery: 2 * time.Minute,
			wantInactive: 30 * time.Second,
		},
		{
			ttl:          5 * time.Minute,
			failingEvery: 2 * time.Minute,
			wantInactive: 90 * time.Second,
		},
	} {
		t.Run(fmt.Sprintf("a pairing of %v, a failing call every %v", tt.ttl, tt.failingEvery), func(t *testing.T) {
			a := ageingWaiting(t, 100, tt.ttl, 10*time.Minute)
			a.During(10*time.Minute, a.called)
			begun, inactive := a.Now, time.Duration(0)
			for a.Now.Sub(begun) < 15*time.Minute {
				a.During(batchEvery, func() []span.Span {
					if a.Now.Sub(begun)%tt.failingEvery != 0 {
						return a.idle()
					}
					return append(a.idle(), a.Failed("shop"))
				})
				if a.status() == graph.Inactive {
					inactive += batchEvery
				}
			}
			if inactive != tt.wantInactive {
				t.Errorf("inactive before the third status for %v, want %v", inactive, tt.wantInactive)
			}
		})
	}
}

func TestAHalfThatComesAfterTheEvictionIsAFailedCallWithoutACallee(t *testing.T) {
	const lateBy = 4
	limits := topologytest.Limits()
	limits.MaxPending, limits.PairingTTL = 1000, 10*time.Second
	limits.MaxTombstones, limits.TombstoneTTL = 2621, 15*time.Second
	a := &ageing{
		Ageing: topologytest.NewAgeing(t, limits),
		t:      t,
	}
	a.During(time.Minute, a.called)
	var late [lateBy][]span.Span
	second := 0
	a.DuringEvery(time.Second, 7*time.Minute, func() []span.Span {
		trace := a.NextTrace()
		spans := a.with(topologytest.TimedHalf(t, kind.Client, trace, "shop", a.Now, true))
		spans = append(spans, late[second%lateBy]...)
		late[second%lateBy] = []span.Span{
			topologytest.TimedHalf(t, kind.Server, trace, "pay", a.Now, true),
		}
		second++
		return append(spans, a.strangersWait(300)...)
	})
	a.want("7m of failed calls whose second half comes 4 s later", graph.Unconfirmed)
	if evicted := a.Builder.Matcher.Stats.TombstoneEvicted; evicted != 0 {
		t.Errorf("%d tombstones evicted, want 0", evicted)
	}
}

func TestHalvesApartLongerThanThePairingHideALiveEdge(t *testing.T) {
	const apart = 15 * time.Second
	for name, tt := range map[string]struct {
		ttl      time.Duration
		lateHalf int
		early    graph.Status
		aDayOn   graph.Status
	}{
		"the half of the caller is late, a pairing of 10 s": {
			ttl:    10 * time.Second,
			early:  graph.Unknown,
			aDayOn: graph.Hidden,
		},
		"the half of the callee is late, a pairing of 10 s": {
			ttl:      10 * time.Second,
			lateHalf: 1,
			early:    graph.Unknown,
			aDayOn:   graph.Hidden,
		},
		"the half of the caller is late, a pairing of 20 s": {
			ttl:    20 * time.Second,
			early:  graph.Active,
			aDayOn: graph.Active,
		},
		"the half of the callee is late, a pairing of 20 s": {
			ttl:      20 * time.Second,
			lateHalf: 1,
			early:    graph.Active,
			aDayOn:   graph.Active,
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := ageingWaiting(t, 100, tt.ttl, time.Minute)
			a.During(10*time.Minute, a.called)
			var waiting []span.Span
			calls := func() []span.Span {
				pair := a.Pair("shop", "pay")
				spans := append(append(a.idle(), waiting...), pair[1-tt.lateHalf])
				waiting = pair[tt.lateHalf : tt.lateHalf+1]
				return spans
			}
			a.DuringEvery(apart, 5*time.Minute+apart, calls)
			a.want("5m15s", tt.early)
			a.DuringEvery(apart, day-5*time.Minute, calls)
			a.want("24h15s", tt.aDayOn)
			if evicted := a.Builder.Matcher.Stats.Evicted; evicted != 0 {
				t.Errorf("%d halves evicted, want 0", evicted)
			}
		})
	}
}

func TestInventedServicesHoldNoMoreEvidenceThanNodes(t *testing.T) {
	a := newAgeing(t)
	for index := range 20 * a.Limits.MaxNodes {
		service := telemetrytest.WorstService(index).Name
		a.After(time.Second, func() []span.Span {
			return []span.Span{
				a.Failed(service),
				a.Unanswered(service),
			}
		})
	}
	if got := len(a.Builder.Graph.Evidence); got != 100 {
		t.Errorf("evidence of %d services, want 100", got)
	}
}

func TestTheFullWaitingSetAllocatesNothingPerBatch(t *testing.T) {
	const size, ring, services = 128, 64, 8
	a := newAgeing(t)
	batches := make([]*batch.Batch, 0, ring)
	for range ring {
		received := a.Batch(repeated(size, func() span.Span {
			trace := a.NextTrace()
			return telemetrytest.NumberedSpan(t, kind.Client, trace, fmt.Sprintf("service-%d", trace%services))
		})...)
		a.Builder.Apply(received)
		batches = append(batches, received)
	}
	next := 0
	allocations := testing.AllocsPerRun(ring, func() {
		a.Builder.Apply(batches[next%ring])
		next++
	})
	evicted := a.Builder.Matcher.Stats.EvictedCaller
	if allocations != 0 || evicted == 0 {
		t.Errorf("%v allocations a batch with %d evictions, want 0 with some", allocations, evicted)
	}
}
