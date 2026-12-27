package main

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

var targets = []string{"x", "y"}

type attemptAt struct {
	At   time.Duration
	Body []byte
}

type scripted struct {
	began    time.Time
	takes    time.Duration
	outcomes []outcome
	broken   error
	seen     []attemptAt
}

func (s *scripted) send(ctx context.Context, body []byte) outcome {
	s.seen = append(s.seen, attemptAt{
		At:   time.Since(s.began),
		Body: bytes.Clone(body),
	})
	if retry.Sleep(ctx, s.takes) != nil {
		return unanswered("no answer", 0)
	}
	if len(s.outcomes) == 0 {
		return accepted(0)
	}
	answered := s.outcomes[0]
	if len(s.outcomes) > 1 {
		s.outcomes = s.outcomes[1:]
	}
	return answered
}

func (s *scripted) close() error {
	return s.broken
}

func (s *scripted) times() []time.Duration {
	at := make([]time.Duration, 0, len(s.seen))
	for _, attempted := range s.seen {
		at = append(at, attempted.At)
	}
	return at
}

func called(source, target string, calls int) expectedEdge {
	return expectedEdge{
		Source: source,
		Target: target,
		Calls:  calls,
	}
}

func testTemplates(graphs int) []template {
	templates := make([]template, graphs)
	for index := range templates {
		templates[index] = template{
			Wire:     []byte("0123456789abcdef"),
			Spans:    5,
			Observed: 4,
			Calls: map[edge]int{
				called("b", targets[index], 0).edge: 1,
				called("a", targets[index], 0).edge: 2,
			},
			spots: []spot{
				{
					start: 8,
					end:   8,
				},
			},
		}
	}
	return templates
}

func driven(t *testing.T, o *options, to ...*scripted) *result {
	t.Helper()
	return drivenWithin(t.Context(), t, o, to...)
}

func drivenWithin(ctx context.Context, t *testing.T, o *options, to ...*scripted) *result {
	t.Helper()
	current, senders := prepared(o, to)
	total, err := current.drive(ctx, senders)
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	return current.result(total)
}

func prepared(o *options, to []*scripted) (*load, []sender) {
	source := clock.System{}
	o.Workers = len(to)
	current := &load{
		clock:     source,
		options:   o,
		templates: testTemplates(o.Graphs),
		began:     source.Now(),
		firstID:   1,
	}
	senders := make([]sender, 0, len(to))
	for _, one := range to {
		one.began = current.began
		senders = append(senders, one)
	}
	return current, senders
}

func TestAPacedRunSendsOnTheScheduleWhateverTheAnswersTake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quick := &scripted{
			takes: 10 * time.Millisecond,
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     10,
			Duration: 300 * time.Millisecond,
		}, quick)
		if diff := cmp.Diff([]time.Duration{0, 100 * time.Millisecond, 200 * time.Millisecond}, quick.times()); diff != "" {
			t.Errorf("sent at (-want +got):\n%s", diff)
		}
		if got.Unsent != 0 || *got.P99Ms != 10 || got.MeasuredRequests != 3 {
			t.Errorf("unsent %d, p99 %v ms, measured %d, want 0, 10, 3", got.Unsent, *got.P99Ms, got.MeasuredRequests)
		}
	})
}

func TestARunBehindItsScheduleEndsInTimeAndShowsItsSlowestAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := &scripted{
			takes: 150 * time.Millisecond,
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     10,
			Duration: 500 * time.Millisecond,
		}, slow)
		want := []time.Duration{0, 150 * time.Millisecond, 300 * time.Millisecond, 450 * time.Millisecond}
		if diff := cmp.Diff(want, slow.times()); diff != "" {
			t.Errorf("sent at (-want +got):\n%s", diff)
		}
		if got.Unsent != 1 || got.Requests != 4 || got.MeasuredRequests != 3 {
			t.Errorf("unsent %d, requests %d, measured %d, want 1, 4, 3", got.Unsent, got.Requests, got.MeasuredRequests)
		}
		if *got.P50Ms != 250 || *got.P99Ms != 300 {
			t.Errorf("p50 %v, p99 %v ms, want 250 and 300, the wait of the request answered after the end", *got.P50Ms, *got.P99Ms)
		}
	})
}

func TestARunWithoutARateSendsTheNextRequestOnTheAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := &scripted{
			takes: 100 * time.Millisecond,
		}
		second := &scripted{
			takes: 100 * time.Millisecond,
		}
		o := &options{
			Graphs:   2,
			Warmup:   250 * time.Millisecond,
			Duration: 450 * time.Millisecond,
		}
		got := driven(t, o, first, second)
		if got.Requests != 10 || got.MeasuredRequests != 4 || got.Unsent != 0 {
			t.Errorf("requests %d, measured %d, unsent %d, want 10, 4, 0", got.Requests, got.MeasuredRequests, got.Unsent)
		}
		want := []expectedEdge{
			called("a", "x", 10),
			called("a", "y", 10),
			called("b", "x", 5),
			called("b", "y", 5),
		}
		if diff := cmp.Diff(want, got.Edges, cmp.AllowUnexported(expectedEdge{})); diff != "" {
			t.Errorf("edges (-want +got):\n%s", diff)
		}
		if got.Observed != 40 || got.Matched != 30 || got.SpansPerRequest != 5 || got.BytesPerRequest != 16 {
			t.Errorf("observed %d, matched %d, spans per request %d, bytes per request %d",
				got.Observed, got.Matched, got.SpansPerRequest, got.BytesPerRequest)
		}
		if from, to := got.MeasuredFromMs-got.StartedAtMs, got.MeasuredToMs-got.StartedAtMs; from != 250 || to != 450 {
			t.Errorf("measured from %d to %d ms, want 250 to 450", from, to)
		}
	})
}

func TestARetrySendsTheSameBytesLaterAndLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusing := &scripted{
			outcomes: []outcome{
				unanswered("Unavailable", 0),
				unanswered("Unavailable", 0),
				unanswered("ResourceExhausted", 7*time.Second),
				accepted(3),
			},
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     1,
			Duration: time.Second,
		}, refusing)
		want := []time.Duration{0, 500 * time.Millisecond, 1250 * time.Millisecond, 8250 * time.Millisecond}
		if diff := cmp.Diff(want, refusing.times()); diff != "" {
			t.Errorf("sent at (-want +got):\n%s", diff)
		}
		for _, attempted := range refusing.seen {
			if !bytes.Equal(attempted.Body, refusing.seen[0].Body) {
				t.Errorf("the attempt at %s sent other bytes", attempted.At)
			}
		}
		if diff := cmp.Diff(map[string]int{
			"Unavailable":       2,
			"ResourceExhausted": 1,
		}, got.Answers); diff != "" {
			t.Errorf("answers (-want +got):\n%s", diff)
		}
		if got.Retries != 3 || got.RejectedSpans != 3 || got.Requests != 1 || got.Unknown != 0 {
			t.Errorf("retries %d, rejected spans %d, requests %d, unknown %d, want 3, 3, 1, 0",
				got.Retries, got.RejectedSpans, got.Requests, got.Unknown)
		}
	})
}

func TestWorkersThatFailTogetherRetryApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		once := []outcome{unanswered("Unavailable", 0), accepted(0)}
		first := &scripted{
			outcomes: once,
		}
		second := &scripted{
			outcomes: once,
		}
		driven(t, &options{
			Graphs:   1,
			Duration: time.Nanosecond,
		}, first, second)
		want := [][]time.Duration{{0, 500 * time.Millisecond}, {0, time.Second}}
		if diff := cmp.Diff(want, [][]time.Duration{first.times(), second.times()}); diff != "" {
			t.Errorf("sent at (-want +got):\n%s", diff)
		}
	})
}

func TestARequestNeverAnsweredIsUnknownAndNotLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silent := &scripted{
			takes: time.Hour,
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     1,
			Duration: time.Second,
		}, silent)
		if got.Unknown != 1 || len(got.Edges) != 0 || got.Observed != 0 || got.P99Ms != nil || got.Requests != 0 || got.Refused != 0 || got.MeasuredRequests != 0 {
			t.Errorf("unknown %d, edges %v, observed %d, p99 %v, requests %d, refused %d, measured %d",
				got.Unknown, got.Edges, got.Observed, got.P99Ms, got.Requests, got.Refused, got.MeasuredRequests)
		}
		times := silent.times()
		if times[1] != 5500*time.Millisecond {
			t.Errorf("the second attempt is at %s, want 5.5s: 5 s without an answer and half a second", times[1])
		}
		last := times[len(times)-1]
		if last > 5*time.Minute || last < 4*time.Minute+30*time.Second {
			t.Errorf("the last attempt is at %s, want one in the last half a minute of the 5 minutes", last)
		}
	})
}

func TestARefusedRequestIsNotSentAgainAndIsNotExpected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusing := &scripted{
			outcomes: []outcome{refusedForGood("Unauthenticated")},
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     1,
			Duration: time.Second,
		}, refusing)
		if len(refusing.seen) != 1 || got.Refused != 1 || got.Requests != 0 || got.Unknown != 0 || len(got.Edges) != 0 {
			t.Errorf("attempts %d, refused %d, requests %d, unknown %d, edges %v",
				len(refusing.seen), got.Refused, got.Requests, got.Unknown, got.Edges)
		}
	})
}

func TestAStoppedRunSendsNothingMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()
		quick := &scripted{}
		got := drivenWithin(ctx, t, &options{
			Graphs:   1,
			Rate:     10,
			Duration: time.Hour,
		}, quick)
		if len(quick.seen) != 3 || got.Requests != 3 || got.Unknown != 0 {
			t.Errorf("attempts %d, requests %d, unknown %d, want 3, 3, 0", len(quick.seen), got.Requests, got.Unknown)
		}
	})
}

func TestWhatWasNotSentIsWhatTheScheduleHasLeft(t *testing.T) {
	current, _ := prepared(&options{
		Graphs:   1,
		Rate:     0.7,
		Duration: 9500 * time.Millisecond,
	}, []*scripted{{}})
	total := newTally(1)
	total.accepted[0], total.unknown, total.refused = 2, 1, 2
	if got := current.result(total); got.Unsent != 2 {
		t.Errorf("unsent %d, want 2: seven requests are due before the end, five were sent", got.Unsent)
	}
}

type unavailable struct {
	began  time.Time
	from   time.Duration
	until  time.Duration
	pauses bool
}

func (u *unavailable) send(ctx context.Context, _ []byte) outcome {
	if retry.Sleep(ctx, 9*time.Millisecond) != nil {
		return unanswered("no answer", 0)
	}
	at := time.Since(u.began)
	if at < u.from || at >= u.until {
		return accepted(0)
	}
	if !u.pauses || retry.Sleep(ctx, u.until-at) != nil {
		return unanswered("Unavailable", 0)
	}
	return accepted(0)
}

func (u *unavailable) close() error {
	return nil
}

func TestTheScheduleIsCaughtUpOnlyWhenTheServerComesBackInTime(t *testing.T) {
	tests := []struct {
		name         string
		from         time.Duration
		until        time.Duration
		pauses       bool
		wantUnknown  int
		wantUnsent   int
		wantCaughtUp bool
	}{
		{
			name:         "back after ten seconds",
			from:         time.Minute,
			until:        70 * time.Second,
			wantCaughtUp: true,
		},
		{
			name:         "a pause of a second at the end of a healthy run",
			from:         99 * time.Second,
			until:        100 * time.Second,
			pauses:       true,
			wantUnsent:   44,
			wantCaughtUp: true,
		},
		{
			name:       "back too late to work everything off",
			from:       time.Minute,
			until:      88 * time.Second,
			wantUnsent: 1524,
		},
		{
			name:        "never back",
			from:        time.Minute,
			until:       time.Hour,
			wantUnknown: 1,
			wantUnsent:  1799,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				current, _ := prepared(&options{
					Graphs:   1,
					Rate:     45,
					Duration: 100 * time.Second,
				}, nil)
				current.options.Workers = 1
				server := &unavailable{
					began:  current.began,
					from:   tt.from,
					until:  tt.until,
					pauses: tt.pauses,
				}
				total, err := current.drive(t.Context(), []sender{server})
				if err != nil {
					t.Fatalf("drive: %v", err)
				}
				got := current.result(total)
				if got.Unknown != tt.wantUnknown || got.Unsent != tt.wantUnsent || *got.CaughtUp != tt.wantCaughtUp {
					t.Errorf("unknown %d, unsent %d, caught up %v, want %d, %d, %v",
						got.Unknown, got.Unsent, *got.CaughtUp, tt.wantUnknown, tt.wantUnsent, tt.wantCaughtUp)
				}
			})
		})
	}
}

func TestTheScheduleMayBeBehindByTheTimeOfOneAttempt(t *testing.T) {
	current, _ := prepared(&options{
		Graphs: 1,
		Rate:   3,
	}, nil)
	most := int(3 * answerWithin.Seconds())
	if !*current.caughtUp(most) || *current.caughtUp(most + 1) {
		t.Errorf("caught up with %d unsent: %v, with one more: %v, want true, false",
			most, *current.caughtUp(most), *current.caughtUp(most + 1))
	}
	current.options.Rate = 0
	if got := current.caughtUp(0); got != nil {
		t.Errorf("caught up without a schedule = %v, want no answer", *got)
	}
}

func TestAWarmupIsLeftOutOfTheWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowAtFirst := &scripted{
			takes:    100 * time.Millisecond,
			outcomes: []outcome{unanswered("Unavailable", 0), accepted(0)},
		}
		got := driven(t, &options{
			Graphs:   1,
			Rate:     1,
			Warmup:   500 * time.Millisecond,
			Duration: 3 * time.Second,
		}, slowAtFirst)
		if *got.P50Ms != 100 || *got.P99Ms != 100 || got.MeasuredRequests != 3 {
			t.Errorf("p50 %v, p99 %v ms, measured %d, want 100, 100, 3: the retried request was due in the warmup",
				*got.P50Ms, *got.P99Ms, got.MeasuredRequests)
		}
	})
}

func TestARunStoppedInsideARequestCallsItUnknown(t *testing.T) {
	stops := map[string]time.Duration{
		"while it waits for the answer":     50 * time.Millisecond,
		"while it waits for the next retry": 300 * time.Millisecond,
	}
	for name, after := range stops {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), after)
				defer cancel()
				silent := &scripted{
					takes:    100 * time.Millisecond,
					outcomes: []outcome{unanswered("Unavailable", 0)},
				}
				got := drivenWithin(ctx, t, &options{
					Graphs:   1,
					Rate:     1,
					Duration: time.Hour,
				}, silent)
				if len(silent.seen) != 1 || got.Unknown != 1 || got.Requests != 0 {
					t.Errorf("attempts %d, unknown %d, requests %d, want 1, 1, 0", len(silent.seen), got.Unknown, got.Requests)
				}
			})
		})
	}
}

func TestEveryRequestGetsItsOwnNumberAcrossWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := &scripted{
			takes: time.Second,
		}
		second := &scripted{
			takes: time.Second,
		}
		driven(t, &options{
			Graphs:   1,
			Duration: 3 * time.Second,
		}, first, second)
		seen := map[string]bool{}
		for _, attempted := range append(first.seen, second.seen...) {
			seen[string(attempted.Body[:renumberedIDBytes])] = true
		}
		if len(seen) != 6 {
			t.Errorf("%d different trace ids, want 6", len(seen))
		}
	})
}

func TestTheWaitBetweenAttemptsStopsGrowing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusing := &scripted{
			outcomes: []outcome{unanswered("Unavailable", 0)},
		}
		driven(t, &options{
			Graphs:   1,
			Rate:     1,
			Duration: time.Second,
		}, refusing)
		times := refusing.times()
		if last := times[len(times)-1] - times[len(times)-2]; last != 15*time.Second {
			t.Errorf("the last wait is %s, want 15s, half of the longest backoff for the first of the workers", last)
		}
	})
}

func TestAConnectionThatDoesNotCloseFailsTheRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		current, senders := prepared(&options{
			Graphs:   1,
			Duration: time.Nanosecond,
		}, []*scripted{
			{
				takes: time.Second,
			},
			{
				takes:  time.Second,
				broken: errAnswer,
			},
		})
		if _, err := current.drive(t.Context(), senders); !errors.Is(err, errAnswer) {
			t.Errorf("drive = %v, want %v", err, errAnswer)
		}
	})
}

func TestPercentilesAreReadFromTheSortedWaits(t *testing.T) {
	first, second := newTally(1), newTally(1)
	for wait := 100; wait > 0; wait-- {
		first.latencies = append(first.latencies, time.Duration(wait)*time.Millisecond)
		second.latencies = append(second.latencies, time.Duration(100+wait)*time.Millisecond)
	}
	sorted := merged([]*tally{second, first}).latencies
	got := []float64{*percentile(sorted, p50), *percentile(sorted, p99), *percentile(sorted, 1)}
	if diff := cmp.Diff([]float64{101, 199, 200}, got); diff != "" {
		t.Errorf("percentiles in ms (-want +got):\n%s", diff)
	}
	if none := percentile(nil, p99); none != nil {
		t.Errorf("the percentile of nothing = %v ms, want none", *none)
	}
}

func TestAnEdgeOfAGraphThatWasNotSentIsLeftOut(t *testing.T) {
	current, _ := prepared(&options{
		Graphs: 2,
	}, nil)
	edges, matched := current.edges(&tally{
		accepted: []int{1, 0},
	})
	want := []expectedEdge{called("a", "x", 2), called("b", "x", 1)}
	if diff := cmp.Diff(want, edges, cmp.AllowUnexported(expectedEdge{})); diff != "" || matched != 3 {
		t.Errorf("matched = %d, want 3; edges (-want +got):\n%s", matched, diff)
	}
}
