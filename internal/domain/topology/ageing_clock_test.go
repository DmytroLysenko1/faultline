package topology_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/batch"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
)

func idleForAnHour(t *testing.T) *ageing {
	t.Helper()
	a := calledForTenMinutes(t)
	a.During(time.Hour, a.idle)
	return a
}

func (a *ageing) setBack(by time.Duration) {
	a.Now = a.Now.Add(-by)
}

func TestAPauseAndTheLongestPairingFitTheActiveWindow(t *testing.T) {
	got := [3]time.Duration{
		clock.LongestStep,
		clock.ActiveFor,
		matcher.MaxServedTTL,
	}
	want := [3]time.Duration{
		35 * time.Second,
		5 * time.Minute,
		5 * time.Minute,
	}
	if got != want {
		t.Errorf("[LongestStep, ActiveFor, MaxServedTTL] = %v, want %v: a step must be shorter and a pairing not longer than ActiveFor", got, want)
	}
}

func TestATimeJumpAheadDoesNotStopTheAgeing(t *testing.T) {
	for _, jump := range []time.Duration{
		time.Minute,
		26 * time.Hour,
		1000 * time.Hour,
	} {
		t.Run(jump.String(), func(t *testing.T) {
			a := calledForTenMinutes(t)
			before := a.Now
			a.Now = a.Now.Add(jump)
			a.During(2*time.Minute, a.idle)
			a.want("ahead", graph.Active)
			a.Now = before.Add(2 * time.Minute)
			a.During(10*time.Minute, a.idle)
			a.want("back", graph.Inactive)
			if lag := a.Now.Sub(a.Builder.Snapshot().LastDataAt); lag < 0 || lag > 35*time.Second {
				t.Errorf("the time of the last data is %v behind the data, want 0s to 35s", lag)
			}
			a.During(batchEvery, a.called)
			a.want("the next call", graph.Active)
		})
	}
}

func TestAClockSetBackByTheLengthOfAGapHidesTheGap(t *testing.T) {
	const gap = 10 * time.Minute
	for _, tt := range []struct {
		setBack time.Duration
		want    graph.Status
	}{
		{
			want: graph.Unknown,
		},
		{
			setBack: 9*time.Minute + 24*time.Second,
			want:    graph.Unknown,
		},
		{
			setBack: 9*time.Minute + 25*time.Second,
			want:    graph.Inactive,
		},
		{
			setBack: 10*time.Minute + 30*time.Second,
			want:    graph.Inactive,
		},
		{
			setBack: 10*time.Minute + 36*time.Second,
			want:    graph.Unknown,
		},
	} {
		t.Run(tt.setBack.String(), func(t *testing.T) {
			a := idleForAnHour(t)
			a.setBack(tt.setBack)
			a.After(gap, a.idle)
			for received := range 10 {
				if got := a.status(); got != tt.want {
					t.Errorf("batch %d after the gap: status %d, want %d", received+1, got, tt.want)
				}
				a.After(5*time.Second, a.idle)
			}
		})
	}
}

func TestAGapWhileTheClockStandsIsSeen(t *testing.T) {
	for _, setBack := range []time.Duration{
		30 * time.Second,
		time.Minute,
		10 * time.Minute,
	} {
		for name, received := range map[string]func(a *ageing) *batch.Batch{
			"a batch": func(a *ageing) *batch.Batch {
				return a.Batch(a.idle()...)
			},
			"a heartbeat": func(a *ageing) *batch.Batch {
				return new(batch.Heartbeat(batch.AtOnce(a.Now)))
			},
		} {
			t.Run(fmt.Sprintf("%v, then %s", setBack, name), func(t *testing.T) {
				a := idleForAnHour(t)
				a.setBack(setBack - batchEvery)
				a.Builder.Apply(received(a))
				a.After(max(setBack, time.Minute), a.idle)
				a.want("after the gap", graph.Unknown)
			})
		}
	}
}

func TestAClockSetBackRestartsTheDay(t *testing.T) {
	a := calledForTenMinutes(t)
	a.During(23*time.Hour, a.idle)
	a.setBack(6 * time.Hour)
	a.During(2*time.Hour, a.idle)
	a.want("25h without a call, set back 2h ago", graph.Inactive)
	a.During(22*time.Hour-batchEvery, a.idle)
	a.want("24h after the step back", graph.Inactive)
	a.During(2*time.Minute+batchEvery, a.idle)
	a.want("24h2m after the step back", graph.Hidden)
}

func TestAClockSetBackKeepsAnActiveEdgeActive(t *testing.T) {
	for setBack, want := range map[time.Duration]graph.Status{
		6 * time.Hour:    graph.Active,
		80 * time.Second: graph.Active,
		time.Minute:      graph.Unknown,
		41 * time.Second: graph.Active,
	} {
		t.Run(setBack.String(), func(t *testing.T) {
			a := calledForTenMinutes(t)
			a.During(4*time.Minute, a.idle)
			a.setBack(setBack)
			a.DuringEvery(5*time.Second, 3*time.Minute, a.idle)
			a.want("called 7m ago", want)
		})
	}
}

func TestASilenceTheRecordTimesDoNotShowIsNotSeen(t *testing.T) {
	nothing := func(*ageing) {}
	calleeOnly := func(a *ageing) {
		a.Receive(a.calleeOnly()...)
	}
	for name, tt := range map[string]struct {
		every        time.Duration
		silent       time.Duration
		setBack      time.Duration
		beforeTheGap time.Duration
		meanwhile    func(a *ageing)
		want         graph.Status
	}{
		"a new NATS leader, 5 s behind, after 40 s": {
			every:     5 * time.Second,
			silent:    40 * time.Second,
			setBack:   5 * time.Second,
			meanwhile: nothing,
			want:      graph.Inactive,
		},
		"a new NATS leader, 4 s behind, after 40 s": {
			every:     5 * time.Second,
			silent:    40 * time.Second,
			setBack:   4 * time.Second,
			meanwhile: nothing,
			want:      graph.Unknown,
		},
		"a new NATS leader, 10 s behind, after 40 s without the caller": {
			every:     5 * time.Second,
			silent:    40 * time.Second,
			setBack:   10 * time.Second,
			meanwhile: calleeOnly,
			want:      graph.Inactive,
		},
		"the clocks agree, 40 s without the caller": {
			every:     5 * time.Second,
			silent:    40 * time.Second,
			meanwhile: calleeOnly,
			want:      graph.Unknown,
		},
		"batches 30 s apart, 60 s without the caller, set back by 38 s": {
			every:     30 * time.Second,
			silent:    time.Minute,
			setBack:   38 * time.Second,
			meanwhile: calleeOnly,
			want:      graph.Inactive,
		},
		"batches 30 s apart, 60 s without the caller": {
			every:     30 * time.Second,
			silent:    time.Minute,
			meanwhile: calleeOnly,
			want:      graph.Unknown,
		},
		"set back by 34 s, 15 s later the caller is gone for 40 s": {
			every:        5 * time.Second,
			silent:       40 * time.Second,
			setBack:      34 * time.Second,
			beforeTheGap: 15 * time.Second,
			meanwhile:    calleeOnly,
			want:         graph.Inactive,
		},
		"set back by 34 s, a minute later the caller is gone for 40 s": {
			every:        5 * time.Second,
			silent:       40 * time.Second,
			setBack:      34 * time.Second,
			beforeTheGap: time.Minute,
			meanwhile:    calleeOnly,
			want:         graph.Unknown,
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := idleForAnHour(t)
			a.setBack(tt.setBack)
			a.DuringEvery(tt.every, tt.beforeTheGap, a.idle)
			for back := a.Now.Add(tt.silent - tt.every); a.Now.Before(back); {
				a.Now = a.Now.Add(tt.every)
				tt.meanwhile(a)
			}
			a.After(tt.every, a.idle)
			a.want("after the silence", tt.want)
		})
	}
}

func TestAClockSetBackInsideAHoleOfOneServiceHidesTheHole(t *testing.T) {
	for setBack, want := range map[time.Duration]graph.Status{
		0:                graph.Unknown,
		29 * time.Second: graph.Unknown,
		30 * time.Second: graph.Inactive,
		35 * time.Second: graph.Inactive,
		37 * time.Second: graph.Unknown,
	} {
		t.Run(setBack.String(), func(t *testing.T) {
			a := idleForAnHour(t)
			a.setBack(setBack)
			a.DuringEvery(time.Second, 64*time.Second, a.calleeOnly)
			a.After(time.Second, a.idle)
			a.want("the caller was silent for 65s", want)
		})
	}
}

func TestAStragglerBeforeAJumpBackDoesNotStopTheAgeing(t *testing.T) {
	a := calledForTenMinutes(t)
	a.setBack(40 * time.Second)
	a.Receive(a.idle()...)
	a.setBack(6 * time.Hour)
	a.During(6*time.Minute, a.idle)
	a.want("6m after the jump", graph.Active)
	a.During(time.Minute, a.idle)
	a.want("7m after the jump", graph.Inactive)
}

func TestTheDomainClocksFollowTheStampedTime(t *testing.T) {
	a := calledForTenMinutes(t)
	before, ahead := a.Now, a.Now.Add(26*time.Hour)
	a.Now = ahead
	a.Receive(a.idle()...)
	a.Now = before
	clamped := func() {
		a.Now = a.Now.Add(5 * time.Second)
		received := a.Batch(a.idle()...)
		received.ReceivedAt = ahead
		a.Builder.Apply(received)
	}
	for range 8 {
		clamped()
		a.Restart()
	}
	if got, want := a.Builder.Snapshot().LastDataAt, before.Add(40*time.Second); !got.Equal(want) {
		t.Errorf("40s after the jump, restarted after every batch: last data at %v, want %v", got, want)
	}
	for range 10 * time.Minute / (5 * time.Second) {
		clamped()
	}
	a.want("the receive time stands", graph.Inactive)
	a.Receive(a.Failed("shop"))
	expired := a.Builder.Matcher.Stats.ExpiredCaller
	for range time.Minute / (5 * time.Second) {
		clamped()
	}
	if got := a.Builder.Matcher.Stats.ExpiredCaller - expired; got != 1 {
		t.Errorf("1m after a lost call while the receive time stands: %d calls expired, want 1", got)
	}
}

type clockLead struct {
	Stamped time.Duration
	Written time.Duration
}

func (a *ageing) record(gap time.Duration, lead clockLead, spans ...span.Span) {
	a.t.Helper()
	a.Now = a.Now.Add(gap)
	received := a.Batch(spans...)
	received.StampedAt = a.Now.Add(lead.Stamped)
	received.WrittenAt = a.Now.Add(lead.Written)
	a.Builder.Apply(received)
	a.Restart()
}

func (a *ageing) callsCounted() uint64 {
	return a.Builder.Snapshot().CallsTotal()
}

func TestACallAcrossAJumpOfTheNATSClockIsCounted(t *testing.T) {
	const every = 5 * time.Second
	tests := map[string]struct {
		before time.Duration
		after  time.Duration
		failed bool
		want   graph.Status
	}{
		"6 s ahead": {
			after: 6 * time.Second,
			want:  graph.Inactive,
		},
		"6 s ahead, the call failed": {
			after:  6 * time.Second,
			failed: true,
			want:   graph.Inactive,
		},
		"30 s ahead": {
			after: 30 * time.Second,
			want:  graph.Inactive,
		},
		"1 h ahead": {
			after: time.Hour,
			want:  graph.Unknown,
		},
		"back from 20 s behind": {
			before: -20 * time.Second,
			want:   graph.Inactive,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a := newAgeing(t)
			for range 2 {
				a.record(every, clockLead{
					Stamped: tt.before,
				}, a.called()...)
			}
			var late []span.Span
			step := func(ahead time.Duration) {
				trace, end := a.NextTrace(), a.Now.Add(every)
				caller := topologytest.TimedHalf(t, kind.Client, trace, "shop", end, tt.failed)
				a.record(every, clockLead{
					Stamped: ahead,
				}, append(late, append(a.Heard("shop", "pay"), caller)...)...)
				late = []span.Span{
					topologytest.TimedHalf(t, kind.Server, trace, "db", end, false),
				}
			}
			for range 118 {
				step(tt.before)
			}
			a.want("before the jump", graph.Inactive)
			for range 24 {
				step(tt.after)
			}
			if got := a.Edge("shop", "db").Calls; got != 141 {
				t.Errorf("%d calls counted, want 141", got)
			}
			a.want("2 min after the jump", tt.want)
		})
	}
}

func TestACallSentAgainAfterAJumpOfTheNATSClockIsCountedOnce(t *testing.T) {
	const every = 5 * time.Second
	ahead := clockLead{
		Stamped: time.Hour,
	}
	a := newAgeing(t)
	call := a.Pair("shop", "pay")
	a.record(every, clockLead{}, call...)
	a.record(every, ahead, a.Heard("shop", "pay")...)
	a.record(every, ahead, call...)
	if got := a.callsCounted(); got != 1 {
		t.Errorf("a call sent again 10 s later is counted %d times, want 1", got)
	}
}

func TestACallIsCountedOnceWhileClocksDifferByASecondAtMost(t *testing.T) {
	const justBefore = time.Millisecond
	for _, apart := range []time.Duration{
		0,
		500 * time.Millisecond,
		time.Second,
	} {
		for name, lead := range map[string]clockLead{
			"NATS ahead": {
				Stamped: apart,
			},
			"NATS back": {
				Stamped: -apart,
			},
			"one machine ahead": {
				Stamped: apart,
				Written: apart,
			},
			"one machine back": {
				Stamped: -apart,
				Written: -apart,
			},
			"the next receiver ahead": {
				Written: apart,
			},
		} {
			t.Run(fmt.Sprintf("%v, %s", apart, name), func(t *testing.T) {
				a := newAgeing(t)
				halves := a.Pair("shop", "pay")
				a.record(time.Second, clockLead{}, halves[0])
				a.record(a.Limits.PairingTTL-apart-justBefore, lead, halves[1])
				if got := a.callsCounted(); got != 1 {
					t.Errorf("the second half just before the end of the wait: %d calls counted, want 1", got)
				}
				a.record(a.Limits.TombstoneTTL-apart-justBefore, clockLead{}, halves...)
				if got := a.callsCounted(); got != 1 {
					t.Errorf("sent again while the call is remembered: %d calls counted, want 1", got)
				}
			})
		}
	}
}

func TestTheWaitEndsAtTheTTLOnTheMovedClock(t *testing.T) {
	for _, apart := range []time.Duration{
		0,
		500 * time.Millisecond,
		time.Second,
	} {
		t.Run(apart.String(), func(t *testing.T) {
			a := newAgeing(t)
			halves := a.Pair("shop", "pay")
			a.record(time.Second, clockLead{}, halves[0])
			a.record(a.Limits.PairingTTL-apart, clockLead{
				Stamped: apart,
				Written: apart,
			}, halves[1])
			if got := a.callsCounted(); got != 0 {
				t.Errorf("the second half at the end of the wait: %d calls counted, want 0", got)
			}
		})
	}
}
