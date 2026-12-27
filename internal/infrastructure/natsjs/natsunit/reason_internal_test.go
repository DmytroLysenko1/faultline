package natsunit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

type unreadSeen struct {
	Labels []string
	Worst  string
	Above  int
	Group  map[string]any
}

func refusedStream(reason string) unreadSeen {
	return unreadSeen{
		Labels: []string{"p0/stream/" + reason},
		Worst:  "p0/stream/" + reason,
		Above:  1,
		Group: map[string]any{
			"partition":     "p0",
			"stream_unread": reason,
		},
	}
}

func doubtedPosition(reason string) unreadSeen {
	return unreadSeen{
		Labels: []string{"p0/position/" + reason},
		Worst:  "p0/position/" + reason,
		Above:  1,
		Group: map[string]any{
			"partition":           "p0",
			"reading_age_seconds": float64(0),
			"bytes":               int64(250),
			"max_bytes":           int64(1_000),
			"fill":                0.25,
			"records":             uint64(10),
			"first_sequence":      uint64(1),
			"last_sequence":       uint64(10),
			"leader":              "n0",
			"oldest_kept_seconds": float64(60),
		},
	}
}

func TestEveryUnreadReasonIsNamed(t *testing.T) {
	tests := []struct {
		name   string
		sweeps int
		stream error
		follow error
		want   unreadSeen
	}{
		{
			name: "not read yet",
			want: unreadSeen{
				Labels: []string{"p0/stream/not_read_yet"},
				Worst:  "p0/stream/not_read_yet",
				Above:  1,
				Group: map[string]any{
					"partition":     "p0",
					"stream_unread": "not_read_yet",
				},
			},
		},
		{
			name:   "no leader",
			sweeps: 1,
			stream: natsjs.ErrNoLeader,
			want:   refusedStream("no_leader"),
		},
		{
			name:   "no quorum",
			sweeps: 1,
			stream: natsjs.ErrNoQuorum,
			want:   refusedStream("no_quorum"),
		},
		{
			name:   "stream missing",
			sweeps: 1,
			stream: jetstream.ErrStreamNotFound,
			want:   refusedStream("missing"),
		},
		{
			name:   "no answer in time",
			sweeps: 1,
			stream: context.DeadlineExceeded,
			want:   refusedStream("no_answer"),
		},
		{
			name:   "an answer without the server time",
			sweeps: 1,
			stream: tail.ErrNoServerTime,
			want:   refusedStream("failed"),
		},
		{
			name:   "anything else",
			sweeps: 1,
			stream: errors.New("no such reason"),
			want:   refusedStream("failed"),
		},
		{
			name:   "position beyond the tail",
			sweeps: 1,
			follow: tail.ErrBeyondTail,
			want:   doubtedPosition("position_beyond_tail"),
		},
		{
			name:   "records gone",
			sweeps: 1,
			follow: tail.ErrRecordsGone,
			want:   doubtedPosition("records_gone"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			watch, reads := tailsOf(rights.AllName, 1, watchClock, answersWith(watchClock))
			if tt.stream != nil {
				reads.answer = refusesWith(fmt.Errorf("read stream: %w", tt.stream))
			}
			watch.config.Follow = func(*tail.Reading) error {
				return tt.follow
			}
			watchClock.Advance(tail.FreshFor + time.Second)
			for range tt.sweeps {
				watch.sweep(t.Context())
			}
			sample := sampledBy(t, watch, watchClock.Now())
			evaluator := selfalert.NewEvaluator(selfalert.ReadRules(tail.FreshFor))
			got := unreadSeen{
				Labels: labelsOf(sample.Reads.Unread),
				Group:  groupValues(t, watch.statsGroups(t.Context())),
			}
			for range 2 {
				for _, line := range evaluator.Evaluate(sample) {
					got.Worst, got.Above = line.Reading.Partition, line.Reading.Above
				}
				sample.Now = sample.Now.Add(rolestack.ReportInterval)
			}
			difftest.Assert(t, "the unread reason", tt.want, got)
		})
	}
}
