package matcher_test

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/kind"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/call"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/role"
)

type batchStep struct {
	At    time.Duration
	Spans []span.Span
}

type matchOutcome struct {
	Calls []call.Call
	Lost  []call.Lost
	Stats matcher.Stats
}

func (o *matchOutcome) lose(half call.Lost) {
	o.Lost = append(o.Lost, half)
}

func ignoreLost(call.Lost) {
}

func beginAt(pairing *matcher.Matcher, offset time.Duration) {
	now := telemetrytest.Epoch().Add(offset)
	pairing.Begin(now, now)
}

func matcherOf(tb testing.TB, limits matcher.Limits, lost func(call.Lost)) *matcher.Matcher {
	tb.Helper()
	pairing, err := matcher.New(limits, lost)
	if err != nil {
		tb.Fatalf("matcher.New(%+v): %v", limits, err)
	}
	return pairing
}

func runMatcher(t *testing.T, limits matcher.Limits, steps []batchStep) matchOutcome {
	t.Helper()
	var outcome matchOutcome
	pairing := matcherOf(t, limits, outcome.lose)
	for _, step := range steps {
		beginAt(pairing, step.At)
		for _, span := range step.Spans {
			if matched, result := pairing.Match(&span); result == matcher.OutcomeMatched {
				outcome.Calls = append(outcome.Calls, matched)
			}
		}
	}
	outcome.Stats = pairing.Stats
	return outcome
}

func testLimits() matcher.Limits {
	return matcher.Limits{
		TTL:           10 * time.Second,
		MaxPending:    2,
		TombstoneTTL:  60 * time.Second,
		MaxTombstones: 2,
	}
}

func TestCallMatcher(t *testing.T) {
	failedDeadline := map[string]string{
		"rpc.response.status_code": "DEADLINE_EXCEEDED",
	}
	okGRPC := map[string]string{
		"rpc.response.status_code": "OK",
	}
	tests := []struct {
		Name    string
		Args    func(t *testing.T) (matcher.Limits, []batchStep)
		Want    matchOutcome
		WantErr error
	}{
		{
			Name: "client then server",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
							telemetrytest.Server(t, 1, 2, "cart", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed: 2,
					Matched:  1,
				},
			},
		},
		{
			Name: "server then client in different batches",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Server(t, 1, 2, "cart", nil),
						},
					},
					{
						At: 3 * time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed: 2,
					Matched:  1,
				},
			},
		},
		{
			Name: "same caller half twice is a duplicate",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Stats: matcher.Stats{
					Observed:  2,
					Duplicate: 1,
					Pending:   1,
				},
			},
		},
		{
			Name: "second server span with the same parent is a duplicate",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Server(t, 1, 2, "cart", nil),
							telemetrytest.Server(t, 1, 3, "cart", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Stats: matcher.Stats{
					Observed:  2,
					Duplicate: 1,
					Pending:   1,
				},
			},
		},
		{
			Name: "retried batch with both halves inside the tombstone window",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				pair := []span.Span{
					telemetrytest.Client(t, 1, 1, "frontend", nil),
					telemetrytest.Server(t, 1, 2, "cart", nil),
				}
				return testLimits(), []batchStep{
					{
						Spans: pair,
					},
					{
						At:    12 * time.Second,
						Spans: pair,
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed:  4,
					Matched:   1,
					Duplicate: 2,
				},
			},
		},
		{
			Name: "retry after the tombstone window counts again (best effort)",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				pair := []span.Span{
					telemetrytest.Client(t, 1, 1, "frontend", nil),
					telemetrytest.Server(t, 1, 2, "cart", nil),
				}
				return testLimits(), []batchStep{
					{
						Spans: pair,
					},
					{
						At:    60 * time.Second,
						Spans: pair,
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed: 4,
					Matched:  2,
				},
			},
		},
		{
			Name: "half still waits just before ttl",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
					{
						At: 10*time.Second - time.Nanosecond,
					},
				}
			},
			Want: matchOutcome{
				Stats: matcher.Stats{
					Observed: 1,
					Pending:  1,
				},
			},
		},
		{
			Name: "caller without answer expires at ttl and keeps its failure",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", map[string]string{
								"rpc.response.status_code": "UNAVAILABLE",
							}),
						},
					},
					{
						At: 10 * time.Second,
					},
				}
			},
			Want: matchOutcome{
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
						Failed:  true,
					},
				},
				Stats: matcher.Stats{
					Observed:      1,
					Expired:       1,
					ExpiredCaller: 1,
				},
			},
		},
		{
			Name: "retry of an expired caller is a duplicate, not a second unanswered call",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
					{
						At: 10 * time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
					{
						At: 30 * time.Second,
					},
				}
			},
			Want: matchOutcome{
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
					},
				},
				Stats: matcher.Stats{
					Observed:      2,
					Duplicate:     1,
					Expired:       1,
					ExpiredCaller: 1,
				},
			},
		},
		{
			Name: "late server after its caller expired waits and expires on its own",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
					{
						At: 10 * time.Second,
						Spans: []span.Span{
							telemetrytest.Server(t, 1, 2, "cart", nil),
						},
					},
					{
						At: 20 * time.Second,
					},
				}
			},
			Want: matchOutcome{
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
					},
					{
						Service: telemetrytest.Service("cart"),
						Side:    role.Callee,
					},
				},
				Stats: matcher.Stats{
					Observed:      2,
					Expired:       2,
					ExpiredCaller: 1,
				},
			},
		},
		{
			Name: "full buffer evicts the oldest half, not the newest",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
							telemetrytest.Client(t, 2, 1, "checkout", nil),
							telemetrytest.Client(t, 3, 1, "cart", nil),
						},
					},
					{
						At: time.Second,
						Spans: []span.Span{
							telemetrytest.Server(t, 2, 2, "payment", nil),
							telemetrytest.Server(t, 1, 2, "currency", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("checkout"),
						Callee: telemetrytest.Service("payment"),
					},
				},
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
						Evicted: true,
					},
				},
				Stats: matcher.Stats{
					Observed:      5,
					Matched:       1,
					Evicted:       1,
					EvictedCaller: 1,
					Pending:       2,
				},
			},
		},
		{
			Name: "second half pairs with a full buffer without evicting",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
							telemetrytest.Client(t, 2, 1, "checkout", nil),
							telemetrytest.Server(t, 1, 2, "cart", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed: 3,
					Matched:  1,
					Pending:  1,
				},
			},
		},
		{
			Name: "evicted callee does not count as an evicted caller",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Server(t, 1, 2, "cart", nil),
							telemetrytest.Client(t, 2, 1, "checkout", nil),
							telemetrytest.Client(t, 3, 1, "frontend", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("cart"),
						Side:    role.Callee,
						Evicted: true,
					},
				},
				Stats: matcher.Stats{
					Observed: 3,
					Evicted:  1,
					Pending:  2,
				},
			},
		},
		{
			Name: "root server, database client and internal span",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.NewSpan(t, telemetrytest.SpanSpec{
								Kind:    kind.Server,
								Trace:   1,
								SpanID:  1,
								Service: "frontend",
							}),
							telemetrytest.Client(t, 1, 2, "cart", map[string]string{
								"db.system": "redis",
							}),
							telemetrytest.NewSpan(t, telemetrytest.SpanSpec{
								Kind:    kind.Internal,
								Trace:   1,
								SpanID:  3,
								Service: "cart",
							}),
						},
					},
				}
			},
			Want: matchOutcome{
				Stats: matcher.Stats{
					Observed:   2,
					Unpairable: 2,
				},
			},
		},
		{
			Name: "self-loop is a real call",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "cart", nil),
							telemetrytest.Server(t, 1, 2, "cart", nil),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("cart"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed: 2,
					Matched:  1,
				},
			},
		},
		{
			Name: "caller gave up while callee answered OK: the call failed",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "recommendation", failedDeadline),
							telemetrytest.Server(t, 1, 2, "flagd", okGRPC),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("recommendation"),
						Callee: telemetrytest.Service("flagd"),
						Failed: true,
					},
				},
				Stats: matcher.Stats{
					Observed: 2,
					Matched:  1,
				},
			},
		},
		{
			Name: "callee answered 503 while caller saw OK: the call failed",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Server(t, 1, 2, "payment", map[string]string{
								"http.response.status_code": "503",
							}),
							telemetrytest.Client(t, 1, 1, "checkout", okGRPC),
						},
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("checkout"),
						Callee: telemetrytest.Service("payment"),
						Failed: true,
					},
				},
				Stats: matcher.Stats{
					Observed: 2,
					Matched:  1,
				},
			},
		},
		{
			Name: "time going back does not shorten the wait of a new half",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				return testLimits(), []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "frontend", nil),
						},
					},
					{
						At: 8 * time.Second,
					},
					{
						At: 2 * time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 2, 1, "checkout", nil),
						},
					},
					{
						At: 12 * time.Second,
					},
				}
			},
			Want: matchOutcome{
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("frontend"),
						Side:    role.Caller,
					},
				},
				Stats: matcher.Stats{
					Observed:      2,
					Expired:       1,
					ExpiredCaller: 1,
					Pending:       1,
				},
			},
		},
		{
			Name: "full tombstones evict the oldest, and its retry counts again",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				first := []span.Span{
					telemetrytest.Client(t, 1, 1, "frontend", nil),
					telemetrytest.Server(t, 1, 2, "cart", nil),
				}
				return testLimits(), []batchStep{
					{
						Spans: first,
					},
					{
						At: time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 2, 1, "checkout", nil),
							telemetrytest.Server(t, 2, 2, "payment", nil),
						},
					},
					{
						At: 2 * time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 3, 1, "checkout", nil),
							telemetrytest.Server(t, 3, 2, "shipping", nil),
						},
					},
					{
						At:    3 * time.Second,
						Spans: first,
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
					{
						Caller: telemetrytest.Service("checkout"),
						Callee: telemetrytest.Service("payment"),
					},
					{
						Caller: telemetrytest.Service("checkout"),
						Callee: telemetrytest.Service("shipping"),
					},
					{
						Caller: telemetrytest.Service("frontend"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Stats: matcher.Stats{
					Observed:         8,
					Matched:          4,
					TombstoneEvicted: 2,
				},
			},
		},
		{
			Name: "a pair from the middle frees a slot the next caller reuses without losing arrival order",
			Args: func(t *testing.T) (matcher.Limits, []batchStep) {
				limits := testLimits()
				limits.MaxPending = 3
				return limits, []batchStep{
					{
						Spans: []span.Span{
							telemetrytest.Client(t, 1, 1, "a", nil),
							telemetrytest.Client(t, 2, 1, "b", nil),
							telemetrytest.Client(t, 3, 1, "c", nil),
						},
					},
					{
						At: time.Second,
						Spans: []span.Span{
							telemetrytest.Server(t, 2, 2, "cart", nil),
							telemetrytest.Client(t, 4, 1, "d", nil),
						},
					},
					{
						At: 2 * time.Second,
						Spans: []span.Span{
							telemetrytest.Client(t, 5, 1, "e", nil),
						},
					},
					{
						At: time.Minute,
					},
				}
			},
			Want: matchOutcome{
				Calls: []call.Call{
					{
						Caller: telemetrytest.Service("b"),
						Callee: telemetrytest.Service("cart"),
					},
				},
				Lost: []call.Lost{
					{
						Service: telemetrytest.Service("a"),
						Side:    role.Caller,
						Evicted: true,
					},
					{
						Service: telemetrytest.Service("c"),
						Side:    role.Caller,
					},
					{
						Service: telemetrytest.Service("d"),
						Side:    role.Caller,
					},
					{
						Service: telemetrytest.Service("e"),
						Side:    role.Caller,
					},
				},
				Stats: matcher.Stats{
					Observed:         6,
					Matched:          1,
					Evicted:          1,
					EvictedCaller:    1,
					Expired:          3,
					ExpiredCaller:    3,
					TombstoneEvicted: 2,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			limits, steps := tt.Args(t)
			got := runMatcher(t, limits, steps)
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNewCallMatcherRejectsInvalidLimits(t *testing.T) {
	tests := []struct {
		Name    string
		Args    func(*matcher.Limits)
		Want    string
		WantErr error
	}{
		{
			Name: "zero ttl",
			Args: func(l *matcher.Limits) {
				l.TTL = 0
			},
			Want:    "invalid matcher limits: matcher.TTL: 0s must be positive",
			WantErr: matcher.ErrInvalidLimits,
		},
		{
			Name: "zero max pending",
			Args: func(l *matcher.Limits) {
				l.MaxPending = 0
			},
			Want:    "invalid matcher limits: matcher.MaxPending: 0 must be positive",
			WantErr: matcher.ErrInvalidLimits,
		},
		{
			Name: "tombstone ttl below pairing ttl",
			Args: func(l *matcher.Limits) {
				l.TombstoneTTL = 5 * time.Second
			},
			Want:    "invalid matcher limits: matcher.TombstoneTTL: 5s must not be below matcher.TTL (10s)",
			WantErr: matcher.ErrInvalidLimits,
		},
		{
			Name: "zero max tombstones",
			Args: func(l *matcher.Limits) {
				l.MaxTombstones = 0
			},
			Want:    "invalid matcher limits: tombstone.MaxTombstones: 0 must be positive",
			WantErr: matcher.ErrInvalidLimits,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			limits := testLimits()
			tt.Args(&limits)
			_, err := matcher.New(limits, ignoreLost)
			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("err = %v, want %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(tt.Want, err.Error()); diff != "" {
				t.Errorf("message mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type recordTimes struct {
	Stamped time.Duration
	Written time.Duration
}

func bothAt(offset time.Duration) recordTimes {
	return recordTimes{
		Stamped: offset,
		Written: offset,
	}
}

func recordLimits() matcher.Limits {
	return matcher.Limits{
		TTL:           10 * time.Second,
		MaxPending:    100,
		TombstoneTTL:  time.Minute,
		MaxTombstones: 100,
	}
}

func expiredBy(pairing *matcher.Matcher, record recordTimes) uint64 {
	before := pairing.Stats.Expired
	pairing.Begin(telemetrytest.Epoch().Add(record.Stamped), telemetrytest.Epoch().Add(record.Written))
	return pairing.Stats.Expired - before
}

func waitingSince(t *testing.T, first recordTimes) *matcher.Matcher {
	t.Helper()
	pairing := matcherOf(t, recordLimits(), ignoreLost)
	expiredBy(pairing, first)
	caller := telemetrytest.NumberedSpan(t, kind.Client, 1, "shop")
	if _, outcome := pairing.Match(&caller); outcome != matcher.OutcomeWaiting {
		t.Fatalf("the first half: outcome %v, want waiting", outcome)
	}
	return pairing
}

func TestAJumpOfTheNATSClockDoesNotEndTheWaitOfAHalf(t *testing.T) {
	const later = 5 * time.Second
	tests := []struct {
		name   string
		before recordTimes
		after  recordTimes
	}{
		{
			name: "a server 6 s ahead takes over",
			after: recordTimes{
				Stamped: later + 6*time.Second,
				Written: later,
			},
		},
		{
			name: "a server 1 h ahead takes over",
			after: recordTimes{
				Stamped: later + time.Hour,
				Written: later,
			},
		},
		{
			name: "back from a server 1 h behind",
			before: recordTimes{
				Stamped: -time.Hour,
			},
			after: bothAt(later),
		},
		{
			name: "the next record comes from a receiver 1 h behind",
			after: recordTimes{
				Stamped: later + time.Hour,
				Written: later - time.Hour,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pairing := waitingSince(t, tt.before)
			if expired := expiredBy(pairing, tt.after); expired != 0 {
				t.Errorf("%d halves expired at the jump, want 0", expired)
			}
			callee := telemetrytest.NumberedSpan(t, kind.Server, 1, "pay")
			_, outcome := pairing.Match(&callee)
			if outcome != matcher.OutcomeMatched {
				t.Errorf("the second half after the jump: outcome %v, want matched", outcome)
			}
		})
	}
}

func TestASilenceThatBothClocksShowEndsTheWait(t *testing.T) {
	for silence, want := range map[time.Duration]uint64{
		10*time.Second - 1: 0,
		10 * time.Second:   1,
		time.Hour:          1,
	} {
		t.Run(silence.String(), func(t *testing.T) {
			pairing := waitingSince(t, recordTimes{})
			if got := expiredBy(pairing, bothAt(silence)); got != want {
				t.Errorf("%d halves expired, want %d", got, want)
			}
		})
	}
}

func TestReceiversThatDisagreeHoldAHalfForFourRecordsAtMost(t *testing.T) {
	pairing := waitingSince(t, recordTimes{})
	var got []uint64
	for record := range 4 {
		got = append(got, expiredBy(pairing, recordTimes{
			Stamped: time.Duration(record+1) * time.Minute,
			Written: time.Duration(record) * -time.Hour,
		}))
	}
	if diff := cmp.Diff([]uint64{0, 0, 0, 1}, got); diff != "" {
		t.Errorf("halves expired by record (-want +got):\n%s", diff)
	}
}

func TestARecordMovesTheWaitByTheSmallerStepButAtLeastAQuarter(t *testing.T) {
	const quarter = 2500 * time.Millisecond
	rng := rand.New(rand.NewPCG(8, 1))
	upTo := func(longest time.Duration) time.Duration {
		return time.Duration(rng.Int64N(int64(longest)))
	}
	pairing := matcherOf(t, recordLimits(), ignoreLost)
	var stamps clock.Monotonic
	var now, lead, previous time.Duration
	for record := range 200_000 {
		now += upTo(8 * time.Second)
		if rng.IntN(20) == 0 {
			lead = upTo(4*time.Minute) - 2*time.Minute
		}
		stamped, written := telemetrytest.Epoch().Add(now+lead), now+upTo(time.Minute)
		waited, stampedBefore := pairing.Clock.Elapsed, stamps.Elapsed

		pairing.Begin(stamped, telemetrytest.Epoch().Add(written))

		want := min(stamps.Advance(stamped)-stampedBefore, max(written-previous, quarter))
		if got := pairing.Clock.Elapsed - waited; got != want {
			t.Fatalf("record %d: the wait grew by %v, want %v", record, got, want)
		}
		previous = written
	}
}

func TestEveryHalfLostWithoutAPairIsReportedOnce(t *testing.T) {
	spans := []span.Span{
		telemetrytest.NumberedSpan(t, kind.Client, 1, "evicted"),
		telemetrytest.NumberedSpan(t, kind.Client, 2, "waiting"),
		telemetrytest.NumberedSpan(t, kind.Client, 2, "waiting"),
		telemetrytest.NumberedSpan(t, kind.Server, 3, "late"),
		telemetrytest.NumberedSpan(t, kind.Client, 4, "late"),
	}

	got := runMatcher(t, testLimits(), []batchStep{
		{
			Spans: spans,
		},
		{
			At: 10 * time.Second,
		},
		{
			At: 11 * time.Second,
		},
	})

	want := []call.Lost{
		{
			Service: telemetrytest.Service("evicted"),
			Side:    role.Caller,
			Evicted: true,
		},
		{
			Service: telemetrytest.Service("waiting"),
			Side:    role.Caller,
			Evicted: true,
		},
		{
			Service: telemetrytest.Service("late"),
			Side:    role.Callee,
		},
		{
			Service: telemetrytest.Service("late"),
			Side:    role.Caller,
		},
	}
	if diff := cmp.Diff(want, got.Lost); diff != "" {
		t.Errorf("lost halves (-want +got):\n%s", diff)
	}
}
