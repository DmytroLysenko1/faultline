package natsunit

import (
	"math"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestTheStreamGroupSaysOnlyWhatWasRead(t *testing.T) {
	limited := tail.Reading{
		First:    5,
		Last:     10,
		Messages: 6,
		Bytes:    900,
		MaxBytes: 1_000,
		Leader:   "n0",
	}
	unlimited := limited
	unlimited.MaxBytes = -1
	empty := tail.Reading{
		First:    11,
		Last:     10,
		MaxBytes: 1_000,
		Leader:   "n0",
	}
	tests := []struct {
		name    string
		reading tail.Reading
		lost    int
		unswept time.Duration
		want    map[string]any
		state   selfalert.State
	}{
		{
			name:    "a stream above its fill",
			reading: limited,
			want: map[string]any{
				"partition":           "p0",
				"reading_age_seconds": float64(6),
				"bytes":               int64(900),
				"max_bytes":           int64(1_000),
				"fill":                0.9,
				"records":             uint64(6),
				"first_sequence":      uint64(5),
				"last_sequence":       uint64(10),
				"leader":              "n0",
				"oldest_kept_seconds": float64(66),
			},
			state: selfalert.StateRaised,
		},
		{
			name:    "one lost read keeps the numbers and names the reason",
			reading: limited,
			lost:    1,
			want: map[string]any{
				"partition":           "p0",
				"stream_unread":       "missing",
				"reading_age_seconds": float64(36),
				"bytes":               int64(900),
				"max_bytes":           int64(1_000),
				"fill":                0.9,
				"records":             uint64(6),
				"first_sequence":      uint64(5),
				"last_sequence":       uint64(10),
				"leader":              "n0",
				"oldest_kept_seconds": float64(96),
			},
			state: selfalert.StateRaised,
		},
		{
			name:    "stream deleted",
			reading: limited,
			lost:    8,
			want: map[string]any{
				"partition":     "p0",
				"stream_unread": "missing",
			},
			state: selfalert.StateRaised,
		},
		{
			name:    "no sweep for over a minute",
			reading: limited,
			unswept: time.Minute,
			want: map[string]any{
				"partition": "p0",
			},
			state: selfalert.StateRaised,
		},
		{
			name:    "no limit",
			reading: unlimited,
			want: map[string]any{
				"partition":           "p0",
				"reading_age_seconds": float64(6),
				"bytes":               int64(900),
				"max_bytes":           int64(-1),
				"records":             uint64(6),
				"first_sequence":      uint64(5),
				"last_sequence":       uint64(10),
				"leader":              "n0",
				"oldest_kept_seconds": float64(66),
			},
			state: selfalert.StateUnknown,
		},
		{
			name:    "an empty stream",
			reading: empty,
			want: map[string]any{
				"partition":           "p0",
				"reading_age_seconds": float64(6),
				"bytes":               int64(0),
				"max_bytes":           int64(1_000),
				"fill":                float64(0),
				"records":             uint64(0),
				"first_sequence":      uint64(11),
				"last_sequence":       uint64(10),
				"leader":              "n0",
			},
			state: selfalert.StateOK,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			reading := tt.reading
			reading.TakenAt, reading.ServerTime = watchClock.Now(), watchClock.Now()
			reading.FirstTime = watchClock.Now().Add(-time.Minute)
			watch, reads := tailsOf(rights.IngesterName, 1, watchClock, answersReading(&reading))
			evaluator := selfalert.NewEvaluator(selfalert.StreamRules())
			watch.sweep(t.Context())
			watchClock.Advance(rolestack.RefreshAhead)
			for range 2 {
				evaluator.Evaluate(sampledBy(t, watch, watchClock.Now()))
			}

			reads.answer = refusesWith(jetstream.ErrStreamNotFound)
			for range tt.lost {
				watchClock.Advance(rolestack.ReportInterval)
				watch.sweep(t.Context())
				evaluator.Evaluate(sampledBy(t, watch, watchClock.Now()))
			}
			watchClock.Advance(tt.unswept)

			difftest.Assert(t, "the stream group", tt.want, groupValues(t, watch.statsGroups(t.Context())))
			difftest.Assert(t, "the state of "+selfalert.StreamNearFull, tt.state, evaluator.Alerts()[0].State)
		})
	}
}

func TestAStreamNeverReadIsUnreadSinceTheStart(t *testing.T) {
	watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
	watch, _ := tailsOf(rights.IngesterName, 1, watchClock, neverAnswers)
	watchClock.Advance(10 * time.Second)

	unread := sampledBy(t, watch, watchClock.Now()).Reads.Unread

	difftest.Assert(t, "unread", []selfalert.Measure{
		{
			Partition: "p0/stream/not_read_yet",
			AtLeast:   10,
			AtMost:    math.Inf(1),
		},
	}, unread)
}
