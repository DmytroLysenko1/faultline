package topology_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/eventtime"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
)

const (
	batchEvery = topologytest.BatchEvery
	day        = 24 * time.Hour
)

type ageing struct {
	*topologytest.Ageing
	t *testing.T
}

func newAgeing(t *testing.T) *ageing {
	t.Helper()
	return &ageing{
		Ageing: topologytest.NewAgeing(t, topologytest.Limits()),
		t:      t,
	}
}

func calledForTenMinutes(t *testing.T) *ageing {
	t.Helper()
	a := newAgeing(t)
	a.During(10*time.Minute, a.called)
	return a
}

func (a *ageing) with(spans ...span.Span) []span.Span {
	return append(a.Pair("api", "db"), spans...)
}

func (a *ageing) others() []span.Span {
	return a.with()
}

func (a *ageing) called() []span.Span {
	return a.with(a.Pair("shop", "pay")...)
}

func (a *ageing) calledWithoutTimes() []span.Span {
	return lo.Map(a.called(), func(half span.Span, _ int) span.Span {
		half.Interval = eventtime.Interval{}
		return half
	})
}

func (a *ageing) idle() []span.Span {
	return a.with(a.Heard("shop", "pay")...)
}

func (a *ageing) callerOnly() []span.Span {
	return a.with(a.Heard("shop")...)
}

func (a *ageing) calleeOnly() []span.Span {
	return a.with(a.Heard("pay")...)
}

func (a *ageing) failing() []span.Span {
	return a.with(a.Failed("shop"))
}

func (a *ageing) status() graph.Status {
	a.t.Helper()
	return a.Edge("shop", "pay").Status
}

func (a *ageing) want(moment string, want graph.Status) {
	a.t.Helper()
	a.WantStatus(moment, "shop", "pay", want)
}

func TestAgeingRows(t *testing.T) {
	tests := map[string]func(a *ageing){
		"dead": func(a *ageing) {
			a.During(5*time.Minute, a.idle)
			a.want("5m", graph.Active)
			a.During(batchEvery, a.idle)
			a.want("5m30s", graph.Inactive)
			a.During(day-5*time.Minute-batchEvery, a.idle)
			a.want("24h", graph.Inactive)
			a.During(batchEvery, a.idle)
			a.want("24h30s", graph.Hidden)
			a.During(batchEvery, a.called)
			a.want("called again", graph.Active)
			if calls := a.Edge("shop", "pay").Calls; calls != 21 {
				a.t.Errorf("called again: %d calls, want 21", calls)
			}
			if edges := len(a.Builder.Snapshot().Edges); edges != 2 {
				a.t.Errorf("called again: %d edges, want 2", edges)
			}
		},
		"dead-and-its-caller-silent": func(a *ageing) {
			a.During(5*time.Minute, a.others)
			a.want("5m", graph.Active)
			a.During(batchEvery, a.others)
			a.want("5m30s", graph.Unknown)
			a.During(day-5*time.Minute-batchEvery, a.others)
			a.want("24h", graph.Unknown)
			a.During(batchEvery, a.others)
			a.want("24h30s", graph.Hidden)
			a.During(batchEvery, a.called)
			a.want("called again", graph.Active)
		},
		"source-clock-behind": func(a *ageing) {
			a.During(25*time.Hour, func() []span.Span {
				late := a.Now.Add(-10 * time.Minute)
				return a.with(topologytest.TimedPair(a.t, a.NextTrace(), "shop", "pay", late, false)...)
			})
			a.want("25h", graph.Active)
		},
		"callee-down": func(a *ageing) {
			a.During(15*time.Minute, a.failing)
			a.want("15m", graph.Unconfirmed)
			a.During(day, a.failing)
			a.want("24h15m", graph.Unconfirmed)
			a.During(day, a.failing)
			a.want("48h15m", graph.Unconfirmed)
			a.During(5*time.Minute+batchEvery, a.idle)
			a.want("5m30s after the last failed call", graph.Unconfirmed)
			a.During(batchEvery, a.idle)
			a.want("6m after the last failed call", graph.Inactive)
			a.During(day-5*time.Minute-batchEvery, a.idle)
			a.want("24h30s after the last failed call", graph.Inactive)
			a.During(batchEvery, a.idle)
			a.want("24h1m after the last failed call", graph.Hidden)
			a.During(batchEvery, a.called)
			a.want("answered again", graph.Active)
		},
		"callee-down-then-the-caller-silent": func(a *ageing) {
			a.During(25*time.Hour, a.failing)
			a.During(day+batchEvery, a.others)
			a.want("24h30s after the last failed call", graph.Unknown)
			a.During(batchEvery, a.others)
			a.want("24h1m after the last failed call", graph.Hidden)
		},
		"failures-stop-before-a-pause": func(a *ageing) {
			a.During(30*time.Hour, a.failing)
			a.During(day, a.idle)
			a.want("24h after the last failed call", graph.Inactive)
			a.After(25*time.Hour+batchEvery, a.idle)
			a.want("resumed", graph.Unknown)
			a.During(day, a.idle)
			a.want("24h after the resume", graph.Inactive)
			a.During(batchEvery, a.idle)
			a.want("24h30s after the resume", graph.Hidden)
		},
		"callee-answers-telemetry-lost": func(a *ageing) {
			unanswered := func() []span.Span {
				return a.with(a.Unanswered("shop"))
			}
			a.During(15*time.Minute, unanswered)
			a.want("15m", graph.Unknown)
			a.During(day, unanswered)
			a.want("24h15m", graph.Hidden)
		},
		"revision-stands": func(a *ageing) {
			quiet := func() []span.Span {
				return a.Heard("shop", "pay")
			}
			a.During(2*time.Minute, quiet)
			a.Builder.Fire()
			before := a.Builder.Snapshot()
			for _, step := range []struct {
				length time.Duration
				want   graph.Status
			}{
				{
					want: graph.Active,
				},
				{
					length: 4 * time.Minute,
					want:   graph.Inactive,
				},
				{
					length: day,
					want:   graph.Hidden,
				},
			} {
				a.During(step.length, quiet)
				a.Builder.Fire()
				a.want("no new calls", step.want)
				after := a.Builder.Snapshot()
				if after.Revision != before.Revision || after.CallsTotal() != before.CallsTotal() {
					a.t.Errorf("status %d: revision %d with %d calls, want %d with %d",
						step.want, after.Revision, after.CallsTotal(), before.Revision, before.CallsTotal())
				}
			}
		},
		"quiet-system": func(a *ageing) {
			a.DuringEvery(10*time.Minute, 80*time.Minute, a.others)
			a.want("1h20m", graph.Active)
			a.After(10*time.Minute, a.others)
			a.want("1h30m", graph.Unknown)
		},
		"calls-of-the-callee-come-without-a-caller": func(a *ageing) {
			a.During(6*time.Minute, a.idleWithAStranger)
			a.want("6m", graph.Unknown)
			a.During(6*time.Minute, a.idle)
			a.want("6m after the last of them", graph.Inactive)
		},
		"calls-without-a-caller-do-not-hold-a-dead-edge": func(a *ageing) {
			a.During(day, a.idleWithAStranger)
			a.want("24h", graph.Unknown)
			a.During(batchEvery, a.idle)
			a.want("24h30s", graph.Hidden)
		},
		"callee-hangs-for-shop-and-serves-others": func(a *ageing) {
			a.During(5*time.Minute+batchEvery, func() []span.Span {
				return append(a.callerOnly(), a.Pair("api", "pay")...)
			})
			a.want("5m30s", graph.Inactive)
		},
		"the-caller-returns-after-a-silence": func(a *ageing) {
			a.returnsAfterSixMinutes(a.others)
		},
		"the-caller-alone-returns-after-a-silence": func(a *ageing) {
			a.returnsAfterSixMinutes(a.calleeOnly)
		},
		"the-callee-returns-after-a-silence": func(a *ageing) {
			a.returnsAfterSixMinutes(a.callerOnly)
		},
		"failing-then-the-caller-silent": func(a *ageing) {
			a.lostNowAndThenThenSilent(a.Failed)
		},
		"unanswered-then-the-caller-silent": func(a *ageing) {
			a.lostNowAndThenThenSilent(a.Unanswered)
		},
		"the-caller-loses-four-minutes": func(a *ageing) {
			a.During(4*time.Minute, a.others)
			a.During(2*time.Minute, a.idle)
			a.want("back for 2m", graph.Unknown)
			a.During(3*time.Minute, a.idle)
			a.want("back for 5m", graph.Unknown)
			a.During(2*batchEvery, a.idle)
			a.want("back for 6m", graph.Inactive)
		},
		"an-inactive-edge-loses-its-caller": func(a *ageing) {
			a.fallsSilentAfterAnIdleHour(a.others)
		},
		"the-caller-alone-falls-silent": func(a *ageing) {
			a.fallsSilentAfterAnIdleHour(a.calleeOnly)
		},
		"an-inactive-edge-loses-its-callee": func(a *ageing) {
			a.fallsSilentAfterAnIdleHour(a.callerOnly)
		},
		"callee-hangs": func(a *ageing) {
			last := a.Now
			a.During(5*time.Minute, a.callerOnly)
			a.want("5m", graph.Active)
			a.During(batchEvery, a.callerOnly)
			a.want("5m30s", graph.Unknown)
			if got := a.Node("pay").SilentSince; !got.Equal(last) {
				a.t.Errorf("pay is silent since %v, want %v", got, last)
			}
			a.During(day-5*time.Minute-batchEvery, a.callerOnly)
			a.want("24h", graph.Unknown)
			a.During(batchEvery, a.callerOnly)
			a.want("24h30s", graph.Hidden)
		},
		"the-callee-speaks-once-a-minute": func(a *ageing) {
			a.During(5*time.Minute, a.callerOnly)
			for range 30 {
				a.During(batchEvery, a.idle)
				a.want("the callee has just spoken", graph.Unknown)
				a.During(batchEvery, a.callerOnly)
				a.want("the callee is silent for 30s", graph.Unknown)
			}
		},
		"a-gap-every-day": func(a *ageing) {
			for range 3 {
				a.During(23*time.Hour, a.idle)
				a.Now = a.Now.Add(batchEvery)
			}
			a.During(6*time.Minute, a.idle)
			a.want("69h of silence with a gap of 1m every 23h", graph.Inactive)
			a.During(day, a.idle)
			a.want("24h6m without a gap", graph.Hidden)
		},
		"system-off": func(a *ageing) {
			a.After(25*time.Hour+batchEvery, a.others)
			a.want("the first call", graph.Active)
		},
		"pause-swallows-a-call": func(a *ageing) {
			a.pauseOverOneCall(210*time.Second, 25*time.Hour, graph.Active)
		},
		"pause-of-one-minute-swallows-a-call": func(a *ageing) {
			a.pauseOverOneCall(240*time.Second, time.Minute, graph.Active)
		},
		"pause-swallows-a-call-of-a-rare-edge": func(a *ageing) {
			a.pauseOverOneCall(23*time.Hour, 25*time.Hour, graph.Inactive)
		},
		"dead-before-a-pause": func(a *ageing) {
			a.During(4*time.Minute, a.idle)
			a.After(25*time.Hour+batchEvery, a.idle)
			a.want("resumed", graph.Active)
			a.During(5*time.Minute, a.idle)
			a.want("5m after", graph.Active)
			a.During(batchEvery, a.idle)
			a.want("5m30s after", graph.Inactive)
			a.During(day-5*time.Minute-batchEvery, a.idle)
			a.want("24h after", graph.Inactive)
			a.During(batchEvery, a.idle)
			a.want("24h30s after", graph.Hidden)
		},
		"callee-down-across-a-pause": func(a *ageing) {
			a.During(23*time.Hour, a.failing)
			a.Now = a.Now.Add(time.Hour)
			a.During(59*time.Minute, a.failing)
			a.want("23h59m35s of silence", graph.Unconfirmed)
			a.During(time.Minute, a.failing)
			a.want("24h0m35s of silence", graph.Unconfirmed)
			a.During(day, a.failing)
			a.want("a day after the resume", graph.Unconfirmed)
		},
		"calls-begin-during-a-pause": func(a *ageing) {
			a.During(time.Hour, a.idle)
			a.want("idle for 1h", graph.Inactive)
			a.After(40*time.Second, a.idle)
			a.want("resumed after 40s", graph.Unknown)
			a.During(5*time.Minute, a.idle)
			a.want("5m after", graph.Unknown)
			a.During(batchEvery, a.idle)
			a.want("5m30s after, no calls", graph.Inactive)
			a.After(40*time.Second, a.idle)
			a.want("resumed again after 40s", graph.Unknown)
			a.During(batchEvery, a.called)
			a.want("the first seen call", graph.Active)
		},
		"one-call-in-eleven-minutes-is-traced": func(a *ageing) {
			for range 3 {
				a.During(5*time.Minute, a.idle)
				a.want("5m after a traced call", graph.Active)
				a.During(batchEvery, a.idle)
				a.want("5m30s after a traced call", graph.Inactive)
				a.During(5*time.Minute, a.idle)
				a.During(batchEvery, a.called)
				a.want("the next traced call", graph.Active)
			}
		},
		"a-hole-of-one-service-swallows-a-call-of-a-rare-edge": func(a *ageing) {
			a.During(13*time.Hour, a.idle)
			a.During(10*time.Minute, a.calleeOnly)
			a.During(10*time.Hour+50*time.Minute, a.idle)
			a.want("24h after the last call seen", graph.Inactive)
			a.During(batchEvery, a.idle)
			a.want("24h30s after the last call seen", graph.Hidden)
			a.During(batchEvery, a.called)
			a.want("the next call", graph.Active)
		},
		"hidden-before-a-pause": func(a *ageing) {
			a.During(25*time.Hour, a.idle)
			a.After(time.Hour+batchEvery, a.idle)
			a.want("resumed", graph.Hidden)
			a.During(batchEvery, a.called)
			a.want("the next call", graph.Active)
		},
		"two-pauses-a-day-apart": func(a *ageing) {
			a.During(batchEvery, a.idle)
			a.Now = a.Now.Add(time.Hour)
			a.During(day+batchEvery, a.idle)
			a.After(time.Hour+batchEvery, a.idle)
			a.want("24h without a pause between two", graph.Unknown)
		},
		"two-pauses-in-a-row": func(a *ageing) {
			for range 2 {
				a.During(210*time.Second, a.idle)
				a.Now = a.Now.Add(time.Hour)
			}
			a.During(batchEvery, a.idle)
			a.want("8m10s of silence across two pauses", graph.Unknown)
			a.During(5*time.Minute, a.idle)
			a.want("5m after the second", graph.Unknown)
			a.During(batchEvery, a.idle)
			a.want("5m30s after the second", graph.Inactive)
			a.During(batchEvery, a.called)
			a.want("the next call", graph.Active)
		},
		"ingest-off": func(a *ageing) {
			lastData := a.Now
			a.heartbeats(2 * time.Minute)
			generatedAt := a.Builder.Snapshot().GeneratedAt
			for range 25 * time.Hour / batchEvery {
				a.heartbeats(batchEvery)
				after := a.Builder.Snapshot()
				if !after.LastDataAt.Equal(lastData) || !after.GeneratedAt.Equal(generatedAt) {
					a.t.Fatalf("last data at %v, generated at %v, want %v and %v",
						after.LastDataAt, after.GeneratedAt, lastData, generatedAt)
				}
			}
			a.want("25h", graph.Active)
			a.During(batchEvery, a.others)
			a.want("the first call", graph.Active)
		},
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			run(calledForTenMinutes(t))
		})
	}
}

func (a *ageing) idleWithAStranger() []span.Span {
	return append(a.idle(), a.Half(kind.Server, "pay"))
}

func (a *ageing) returnsAfterSixMinutes(silent func() []span.Span) {
	a.t.Helper()
	a.During(6*time.Minute, silent)
	a.want("silent for 6m", graph.Unknown)
	a.During(5*time.Minute, a.idle)
	a.want("back for 5m", graph.Unknown)
	a.During(2*batchEvery, a.idle)
	a.want("back for 6m", graph.Inactive)
}

func (a *ageing) fallsSilentAfterAnIdleHour(silent func() []span.Span) {
	a.t.Helper()
	a.During(time.Hour, a.idle)
	a.want("idle for 1h", graph.Inactive)
	a.During(batchEvery, silent)
	a.want("silent for 30s", graph.Inactive)
	a.During(batchEvery, silent)
	a.want("silent for 1m", graph.Unknown)
}

func (a *ageing) lostNowAndThenThenSilent(lost func(service string) span.Span) {
	a.t.Helper()
	begun := a.Now
	a.During(11*time.Minute+batchEvery, func() []span.Span {
		if a.Now.Sub(begun)%(2*time.Minute) != 0 {
			return a.idle()
		}
		return append(a.idle(), lost("shop"))
	})
	a.During(4*time.Minute, a.calleeOnly)
	for range 4 {
		a.During(batchEvery, a.calleeOnly)
		a.want("the caller is silent for 4m30s to 6m", graph.Unknown)
	}
}

func (a *ageing) heartbeats(length time.Duration) {
	for end := a.Now.Add(length); a.Now.Before(end); {
		a.Now = a.Now.Add(batchEvery)
		a.Builder.Apply(new(batch.Heartbeat(batch.AtOnce(a.Now))))
		a.Builder.Fire()
	}
}

func (a *ageing) pauseOverOneCall(period, pause time.Duration, least graph.Status) {
	a.t.Helper()
	begun := a.Now
	calledEveryPeriod := func() []span.Span {
		if a.Now.Sub(begun)%period != 0 {
			return a.idle()
		}
		return a.called()
	}
	a.During(4*period-batchEvery, calledEveryPeriod)
	a.want("before the pause", least)
	for a.Now = a.Now.Add(batchEvery + pause); a.Now.Sub(begun)%period != 0; {
		a.Now = a.Now.Add(batchEvery)
	}
	for passed := batchEvery; passed <= 2*period; passed += batchEvery {
		a.During(batchEvery, calledEveryPeriod)
		stillUnclear := passed <= 5*time.Minute+batchEvery
		got := a.status()
		if got != graph.Active && got != least && (got != graph.Unknown || !stillUnclear) {
			a.t.Fatalf("a call every %v, a pause of %v, %v after the resume: status %d, want %d", period, pause, passed, got, least)
		}
	}
}

func TestHeartbeatsDoNotAge(t *testing.T) {
	builder, batches := steadyBuilder(t)
	builder.Apply(&batches[0])
	builder.Fire()
	last, before := builder.Snapshot().LastDataAt, builder.Graph.Observed

	builder.Apply(new(batch.Heartbeat(batch.AtOnce(last.Add(25 * time.Hour)))))

	after := builder.Graph.Observed
	after.Arrivals = before.Arrivals
	if after != before {
		t.Errorf("the clock of the data moved from %+v to %+v", before, after)
	}
	if got := builder.Snapshot().LastDataAt; !got.Equal(last) {
		t.Errorf("last data at %v, want %v", got, last)
	}
}

func TestAnEdgeWithFreshCallsIsActiveOrUnknown(t *testing.T) {
	const longestSeenStep = int(clock.LongestStep / time.Second)
	rng := rand.New(rand.NewPCG(5, 6))
	swallowed, seen := 0, map[graph.Status]int{}
	for round := range 20 {
		a := calledForTenMinutes(t)
		period := seconds(30 + rng.IntN(271))
		pauseOneIn := 2 + rng.IntN(30)
		next := a.Now.Add(period)
		for range 600 {
			step := 1 + rng.IntN(longestSeenStep)
			if rng.IntN(pauseOneIn) == 0 {
				step = longestSeenStep + 1 + rng.IntN(900)
			}
			a.Now = a.Now.Add(seconds(step))
			calledAt := time.Time{}
			for ; !next.After(a.Now); next = next.Add(period) {
				calledAt = next
			}
			spans, called := a.idle(), !calledAt.IsZero()
			visible := called && (step <= longestSeenStep || calledAt.Equal(a.Now))
			if visible {
				spans = append(spans, a.Pair("shop", "pay")...)
			}
			if called && !visible {
				swallowed++
			}
			a.Receive(spans...)
			got := a.status()
			seen[got]++
			if got != graph.Active && got != graph.Unknown {
				t.Fatalf("round %d: a call every %v, now %v: status %d", round, period, a.Now, got)
			}
		}
	}
	if swallowed == 0 || seen[graph.Active] == 0 || seen[graph.Unknown] == 0 {
		t.Errorf("the pauses swallowed %d calls, statuses %v: want some calls and both statuses", swallowed, seen)
	}
}

func seconds(count int) time.Duration {
	return time.Duration(count) * time.Second
}

func TestASilentServiceIsNamedWithTheTimeOfItsLastData(t *testing.T) {
	a := calledForTenMinutes(t)
	last := a.Now
	silentSince := func(moment, service string, want time.Time) {
		t.Helper()
		if got := a.Node(service).SilentSince; !got.Equal(want) {
			t.Errorf("%s: %s is silent since %v, want %v", moment, service, got, want)
		}
	}
	a.During(5*time.Minute, a.others)
	silentSince("5m", "shop", time.Time{})
	a.During(batchEvery, a.others)
	silentSince("5m30s", "shop", last)
	silentSince("5m30s", "api", time.Time{})
	a.Restart()
	silentSince("restarted", "shop", last)
	a.During(batchEvery, a.idle)
	silentSince("heard again", "shop", time.Time{})
}

func TestARareFailureBeforeASilenceIsInactiveForOneStep(t *testing.T) {
	const period, every = 285 * time.Second, 5 * time.Second
	a := calledForTenMinutes(t)
	begun := a.Now
	silentFrom := begun.Add(3*period - every)
	lasted := map[graph.Status]time.Duration{}
	for a.Now.Sub(begun) < 30*time.Minute {
		a.After(every, func() []span.Span {
			spans := a.with(a.Pair("api", "pay")...)
			if a.Now.After(silentFrom) {
				return spans
			}
			spans = append(spans, a.Heard("shop")...)
			if a.Now.Sub(begun)%period == 0 {
				spans = append(spans, a.Failed("shop"))
			}
			return spans
		})
		lasted[a.status()] += every
	}
	if lasted[graph.Inactive] != every || lasted[graph.Unknown] == 0 {
		t.Errorf("a failed call every %v, then a silent caller: %v by status, want inactive (2) for %v", period, lasted, every)
	}
}

func TestAnExpiredHalfWithoutACallerIsUnknownFromItsOwnStep(t *testing.T) {
	for name, afterTheHalf := range map[string]func(a *ageing){
		"without a restart": func(*ageing) {},
		"restarted while the half waits": func(a *ageing) {
			a.Restart()
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := calledForTenMinutes(t)
			a.During(2*time.Minute, a.idle)
			a.After(batchEvery, a.idleWithAStranger)
			afterTheHalf(a)
			a.During(batchEvery+5*time.Minute, a.idle)
			a.want("5m after the half expired", graph.Unknown)
			a.During(batchEvery, a.idle)
			a.want("5m30s after the half expired", graph.Inactive)
		})
	}
}

func TestAFailingCallerKeepsAllItsSilentEdges(t *testing.T) {
	a := newAgeing(t)
	a.During(batchEvery, func() []span.Span {
		return append(append(a.called(), a.Pair("shop", "old")...), a.Pair("blog", "old")...)
	})
	a.During(day+batchEvery, a.called)
	a.WantStatus("24h30s without a call", "shop", "old", graph.Hidden)
	a.WantStatus("24h30s without a call", "blog", "old", graph.Hidden)
	a.During(6*time.Minute, a.failing)
	a.WantStatus("pay is down for 6m", "shop", "pay", graph.Unconfirmed)
	a.WantStatus("pay is down for 6m", "shop", "old", graph.Unconfirmed)
	a.WantStatus("pay is down for 6m", "blog", "old", graph.Hidden)
	a.During(6*time.Minute, a.called)
	a.WantStatus("pay is back for 6m", "shop", "pay", graph.Active)
	a.WantStatus("pay is back for 6m, old is silent", "shop", "old", graph.Unknown)
	a.During(day, a.called)
	a.WantStatus("pay is back for 24h6m", "shop", "old", graph.Hidden)
}

func TestOneFailedCallADayKeepsAnEdgeVisible(t *testing.T) {
	a := calledForTenMinutes(t)
	for range 10 {
		a.During(batchEvery, func() []span.Span {
			return append(a.idle(), a.Failed("shop"))
		})
		a.During(day-batchEvery, a.idle)
		a.want("a day with one failed call", graph.Inactive)
	}
}

func TestFailedCallsAddNoNodeAndNoEdge(t *testing.T) {
	a := calledForTenMinutes(t)
	before := a.Builder.Snapshot()

	a.During(25*time.Hour, func() []span.Span {
		spans := a.others()
		for range 10 {
			spans = append(spans, a.Failed("shop"))
		}
		return spans
	})

	after := a.Builder.Snapshot()
	if len(after.Nodes) != len(before.Nodes) || len(after.Edges) != len(before.Edges) {
		t.Errorf("%d nodes and %d edges after the failed calls, want %d and %d",
			len(after.Nodes), len(after.Edges), len(before.Nodes), len(before.Edges))
	}
	a.want("25h of 10 failed calls in a batch", graph.Unconfirmed)
}
