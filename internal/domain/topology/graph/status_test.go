package graph_test

import (
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/clock"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/graph"
)

const (
	markedAt clock.Reading = 1_000_000
	day                    = clock.Reading(clock.VisibleFor / time.Second)
)

func TestStatusAt(t *testing.T) {
	tests := []struct {
		name           string
		silence        clock.Reading
		failedAt       clock.Reading
		calleeFailedAt clock.Reading
		want           graph.Status
	}{
		{
			name: "just called",
			want: graph.Active,
		},
		{
			name:    "300 s",
			silence: 300,
			want:    graph.Active,
		},
		{
			name:     "300 s with a fresh failure",
			silence:  300,
			failedAt: markedAt + 300,
			want:     graph.Active,
		},
		{
			name:    "301 s",
			silence: 301,
			want:    graph.Inactive,
		},
		{
			name:     "301 s, failure 300 s ago",
			silence:  301,
			failedAt: markedAt + 1,
			want:     graph.Unconfirmed,
		},
		{
			name:     "301 s, failure 301 s ago",
			silence:  301,
			failedAt: markedAt,
			want:     graph.Inactive,
		},
		{
			name:    "24 h",
			silence: day,
			want:    graph.Inactive,
		},
		{
			name:     "24 h with a fresh failure",
			silence:  day,
			failedAt: markedAt + day,
			want:     graph.Unconfirmed,
		},
		{
			name:    "24 h and 1 s",
			silence: day + 1,
			want:    graph.Hidden,
		},
		{
			name:     "24 h and 1 s with a fresh failure",
			silence:  day + 1,
			failedAt: markedAt + day + 1,
			want:     graph.Unconfirmed,
		},
		{
			name:           "24 h and 1 s with a fresh failure of the callee itself",
			silence:        day + 1,
			calleeFailedAt: markedAt + day + 1,
			want:           graph.Hidden,
		},
		{
			name:     "24 h and 1 s, the failure came before the last call",
			silence:  day + 1,
			failedAt: markedAt - 1,
			want:     graph.Hidden,
		},
		{
			name:     "30 days with a fresh failure",
			silence:  30 * day,
			failedAt: markedAt + 30*day,
			want:     graph.Unconfirmed,
		},
		{
			name:     "30 days, failure 300 s ago",
			silence:  30 * day,
			failedAt: markedAt + 30*day - 300,
			want:     graph.Unconfirmed,
		},
		{
			name:     "30 days, failure 301 s ago",
			silence:  30 * day,
			failedAt: markedAt + 30*day - 301,
			want:     graph.Inactive,
		},
		{
			name:     "30 days, failure 24 h ago",
			silence:  30 * day,
			failedAt: markedAt + 29*day,
			want:     graph.Inactive,
		},
		{
			name:     "30 days, failure 24 h and 1 s ago",
			silence:  30 * day,
			failedAt: markedAt + 29*day - 1,
			want:     graph.Hidden,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := markedAt + tt.silence
			caller := graph.Evidence{
				HeardAt:  now,
				FailedAt: tt.failedAt,
			}
			callee := graph.Evidence{
				HeardAt:  now,
				FailedAt: tt.calleeFailedAt,
			}
			assertStatus(t, clock.Moment{
				Reading: now,
			}, &caller, &callee, tt.want)
		})
	}
}

func assertStatus(t *testing.T, now clock.Moment, caller, callee *graph.Evidence, want graph.Status) {
	t.Helper()
	edge := graph.Edge{
		CalledAt: markedAt,
	}
	if got := edge.StatusAt(now, caller, callee); got != want {
		t.Errorf("status %d, want %d", got, want)
	}
}

func TestStatusAtAfterPauses(t *testing.T) {
	tests := []struct {
		name    string
		resumes []clock.Reading
		silence clock.Reading
		failed  clock.Reading
		want    graph.Status
	}{
		{
			name:    "active at the resume, 300 s after it",
			resumes: []clock.Reading{300},
			silence: 600,
			want:    graph.Active,
		},
		{
			name:    "active at the resume, 301 s after it",
			resumes: []clock.Reading{300},
			silence: 601,
			want:    graph.Inactive,
		},
		{
			name:    "silent 300 s when the pause began",
			resumes: []clock.Reading{335},
			silence: 335,
			want:    graph.Active,
		},
		{
			name:    "silent 301 s when the pause began",
			resumes: []clock.Reading{336},
			silence: 336,
			want:    graph.Unknown,
		},
		{
			name:    "called in the first batch after the pause",
			resumes: []clock.Reading{0},
			silence: 301,
			want:    graph.Inactive,
		},
		{
			name:    "visible at the resume, 24 h after it",
			resumes: []clock.Reading{day},
			silence: 2 * day,
			want:    graph.Inactive,
		},
		{
			name:    "visible at the resume, 24 h and 1 s after it",
			resumes: []clock.Reading{day},
			silence: 2*day + 1,
			want:    graph.Hidden,
		},
		{
			name:    "silent 301 s when the pause began, 300 s after it",
			resumes: []clock.Reading{336},
			silence: 636,
			want:    graph.Unknown,
		},
		{
			name:    "silent 301 s when the pause began, 301 s after it",
			resumes: []clock.Reading{336},
			silence: 637,
			want:    graph.Inactive,
		},
		{
			name:    "silent 24 h when the pause began",
			resumes: []clock.Reading{day + 35},
			silence: day + 35,
			want:    graph.Unknown,
		},
		{
			name:    "silent 24 h and 1 s when the pause began",
			resumes: []clock.Reading{day + 36},
			silence: day + 36,
			want:    graph.Hidden,
		},
		{
			name:    "silent 24 h with a fresh failure",
			resumes: []clock.Reading{day - 400},
			silence: day,
			failed:  day,
			want:    graph.Unconfirmed,
		},
		{
			name:    "silent 24 h and 1 s with a fresh failure",
			resumes: []clock.Reading{day - 400},
			silence: day + 1,
			failed:  day + 1,
			want:    graph.Unconfirmed,
		},
		{
			name:    "failure visible at the resume, 24 h after it",
			resumes: []clock.Reading{2 * day},
			silence: 3 * day,
			failed:  day + 100,
			want:    graph.Inactive,
		},
		{
			name:    "failure visible at the resume, 24 h and 1 s after it",
			resumes: []clock.Reading{2 * day},
			silence: 3*day + 1,
			failed:  day + 100,
			want:    graph.Hidden,
		},
		{
			name:    "failure silent 24 h and 1 s when the pause began",
			resumes: []clock.Reading{2*day + 36},
			silence: 2*day + 36,
			failed:  day,
			want:    graph.Hidden,
		},
		{
			name:    "failure 301 s ago, two pauses after it",
			resumes: []clock.Reading{900, 1100},
			silence: 1101,
			failed:  800,
			want:    graph.Unknown,
		},
		{
			name:    "failure 301 s ago, one pause after it",
			resumes: []clock.Reading{900},
			silence: 1101,
			failed:  800,
			want:    graph.Unconfirmed,
		},
		{
			name:    "two pauses within 5 min",
			resumes: []clock.Reading{200, 400},
			silence: 401,
			want:    graph.Unknown,
		},
		{
			name:    "called in the first batch after a pause, silent 300 s when the next began",
			resumes: []clock.Reading{0, 335},
			silence: 335,
			want:    graph.Active,
		},
		{
			name:    "300 s after the second pause",
			resumes: []clock.Reading{200, 400},
			silence: 700,
			want:    graph.Unknown,
		},
		{
			name:    "301 s after the second pause",
			resumes: []clock.Reading{200, 400},
			silence: 701,
			want:    graph.Inactive,
		},
		{
			name:    "silent 301 s before the first of two",
			resumes: []clock.Reading{336, 435},
			silence: 436,
			want:    graph.Unknown,
		},
		{
			name:    "24 h without a pause between two",
			resumes: []clock.Reading{200, 200 + day + 35},
			silence: 200 + day + 35,
			want:    graph.Unknown,
		},
		{
			name:    "24 h and 1 s without a pause between two",
			resumes: []clock.Reading{200, 200 + day + 36},
			silence: 200 + day + 36,
			want:    graph.Hidden,
		},
		{
			name:    "pause every 300 s for 2 days",
			resumes: every(300, 2*day),
			silence: 2 * day,
			want:    graph.Unknown,
		},
		{
			name:    "pause every 23 h for 5 days",
			resumes: every(23*3600, 5*day),
			silence: 5 * day,
			want:    graph.Inactive,
		},
		{
			name:    "pause every 25 h for 5 days",
			resumes: every(25*3600, 5*day),
			silence: 5 * day,
			want:    graph.Hidden,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := pausedAt(tt.resumes, tt.silence)
			caller := graph.Evidence{
				HeardAt: now.Reading,
			}
			if tt.failed > 0 {
				caller.FailedAt = markedAt + tt.failed
			}
			callee := graph.Evidence{
				HeardAt: now.Reading,
			}
			assertStatus(t, now, &caller, &callee, tt.want)
		})
	}
}

func every(period, length clock.Reading) []clock.Reading {
	var resumes []clock.Reading
	for at := period; at < length; at += period {
		resumes = append(resumes, at)
	}
	return resumes
}

func pausedAt(resumes []clock.Reading, silence clock.Reading) clock.Moment {
	const longestStep = clock.Reading(clock.LongestStep / time.Second)
	var observed clock.Observed
	at := telemetrytest.Epoch()
	receive := func(gap time.Duration) {
		at = at.Add(gap)
		observed.Advance(at)
	}
	receiveUntil := func(reading clock.Reading) {
		for observed.Reading() < reading {
			receive(time.Duration(min(longestStep, reading-observed.Reading())) * time.Second)
		}
	}
	receive(0)
	for _, resumed := range resumes {
		receiveUntil(markedAt + resumed - longestStep)
		receive(time.Hour)
	}
	receiveUntil(markedAt + silence)
	return observed.Moment()
}

func TestStatusAtNeedsEvidenceForInactive(t *testing.T) {
	const now = markedAt + 1_000
	heard := graph.Evidence{
		HeardAt: now,
	}
	tests := []struct {
		name   string
		caller graph.Evidence
		callee graph.Evidence
		want   graph.Status
	}{
		{
			name:   "the caller speaks and nothing is unanswered",
			caller: heard,
			callee: heard,
			want:   graph.Inactive,
		},
		{
			name: "the caller was heard 35 s ago",
			caller: graph.Evidence{
				HeardAt: now - 35,
			},
			callee: heard,
			want:   graph.Inactive,
		},
		{
			name: "the caller was heard 36 s ago",
			caller: graph.Evidence{
				HeardAt: now - 36,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "a call of the caller failed 301 s ago, then the caller fell silent",
			caller: graph.Evidence{
				HeardAt:  now - 240,
				FailedAt: now - 301,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "a call of the caller had no answer 301 s ago, then the caller fell silent",
			caller: graph.Evidence{
				HeardAt:       now - 240,
				CallUnknownAt: now - 301,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "the caller was not heard since the call",
			caller: graph.Evidence{
				HeardAt: markedAt,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "a call of the caller had no answer 300 s ago",
			caller: graph.Evidence{
				HeardAt:       now,
				CallUnknownAt: now - 300,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "a call of the caller had no answer 301 s ago",
			caller: graph.Evidence{
				HeardAt:       now,
				CallUnknownAt: now - 301,
			},
			callee: heard,
			want:   graph.Inactive,
		},
		{
			name:   "the callee was called by an unknown caller 300 s ago",
			caller: heard,
			callee: graph.Evidence{
				HeardAt:         now,
				CallerUnknownAt: now - 300,
			},
			want: graph.Unknown,
		},
		{
			name:   "the callee was called by an unknown caller 301 s ago",
			caller: heard,
			callee: graph.Evidence{
				HeardAt:         now,
				CallerUnknownAt: now - 301,
			},
			want: graph.Inactive,
		},
		{
			name: "the caller itself is called by an unknown caller",
			caller: graph.Evidence{
				HeardAt:         now,
				CallerUnknownAt: now,
			},
			callee: heard,
			want:   graph.Inactive,
		},
		{
			name:   "the callee itself has failed calls",
			caller: heard,
			callee: graph.Evidence{
				HeardAt:  now,
				FailedAt: now,
			},
			want: graph.Inactive,
		},
		{
			name:   "the callee itself has calls without an answer",
			caller: heard,
			callee: graph.Evidence{
				HeardAt:       now,
				CallUnknownAt: now,
			},
			want: graph.Inactive,
		},
		{
			name: "a failed call beats the missing data",
			caller: graph.Evidence{
				HeardAt:       now,
				FailedAt:      now,
				CallUnknownAt: now,
			},
			callee: graph.Evidence{
				CallerUnknownAt: now,
			},
			want: graph.Unconfirmed,
		},
		{
			name:   "the callee was heard 35 s ago",
			caller: heard,
			callee: graph.Evidence{
				HeardAt: now - 35,
			},
			want: graph.Inactive,
		},
		{
			name:   "the callee was heard 36 s ago",
			caller: heard,
			callee: graph.Evidence{
				HeardAt: now - 36,
			},
			want: graph.Unknown,
		},
		{
			name:   "the callee was never heard",
			caller: heard,
			want:   graph.Unknown,
		},
		{
			name: "an evicted call of the caller proves nothing about activity",
			caller: graph.Evidence{
				HeardAt:   now,
				EvictedAt: now,
			},
			callee: heard,
			want:   graph.Inactive,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertStatus(t, clock.Moment{
				Reading: now,
			}, &tt.caller, &tt.callee, tt.want)
		})
	}
}

func TestStatusAtHoldsAnEdgeWhileCallsAreEvicted(t *testing.T) {
	const now = markedAt + 10*day
	heard := graph.Evidence{
		HeardAt: now,
	}
	tests := []struct {
		name   string
		caller graph.Evidence
		callee graph.Evidence
		want   graph.Status
	}{
		{
			name: "nothing evicted",
			want: graph.Hidden,
		},
		{
			name: "a call of the caller evicted 24 h ago",
			caller: graph.Evidence{
				EvictedAt: now - day,
			},
			want: graph.Unknown,
		},
		{
			name: "a call of the caller evicted 24 h and 1 s ago",
			caller: graph.Evidence{
				EvictedAt: now - day - 1,
			},
			want: graph.Hidden,
		},
		{
			name: "a call of the callee evicted 24 h ago",
			callee: graph.Evidence{
				EvictedAt: now - day,
			},
			want: graph.Unknown,
		},
		{
			name: "a call of the callee evicted 24 h and 1 s ago",
			callee: graph.Evidence{
				EvictedAt: now - day - 1,
			},
			want: graph.Hidden,
		},
		{
			name: "evicted 24 h ago, both are heard",
			caller: graph.Evidence{
				HeardAt:   now,
				EvictedAt: now - day,
			},
			callee: heard,
			want:   graph.Inactive,
		},
		{
			name: "evicted without an answer just now, both are heard",
			caller: graph.Evidence{
				HeardAt:       now,
				EvictedAt:     now,
				CallUnknownAt: now,
			},
			callee: heard,
			want:   graph.Unknown,
		},
		{
			name: "evicted failed just now",
			caller: graph.Evidence{
				HeardAt:   now,
				EvictedAt: now,
				FailedAt:  now,
			},
			callee: heard,
			want:   graph.Unconfirmed,
		},
		{
			name: "no answer without an eviction",
			caller: graph.Evidence{
				HeardAt:       now,
				CallUnknownAt: now,
			},
			callee: heard,
			want:   graph.Hidden,
		},
		{
			name:   "an unknown caller without an eviction",
			caller: heard,
			callee: graph.Evidence{
				HeardAt:         now,
				CallerUnknownAt: now,
			},
			want: graph.Hidden,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertStatus(t, clock.Moment{
				Reading: now,
			}, &tt.caller, &tt.callee, tt.want)
		})
	}
}
