package tail_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	streamP1      = "SPANS_P1"
	answerWithin  = 5 * time.Second
	silentAttempt = 200 * time.Millisecond
)

func at(offset time.Duration) time.Time {
	return time.Date(2026, time.December, 23, 12, 0, 0, 0, time.UTC).Add(offset)
}

func ledBy(peerSilentFor time.Duration) *jetstream.ClusterInfo {
	return &jetstream.ClusterInfo{
		Leader: "n2",
		Replicas: []*jetstream.PeerInfo{
			{
				Name:   "n0",
				Active: peerSilentFor,
			},
			{
				Name:   "n1",
				Active: peerSilentFor,
			},
		},
	}
}

func infoAnswer(t *testing.T, cluster *jetstream.ClusterInfo, stamp time.Time) natsjstest.Verdict {
	t.Helper()
	payload, err := json.Marshal(&jetstream.StreamInfo{
		Config: jetstream.StreamConfig{
			Name:     streamP1,
			Replicas: 3,
			MaxBytes: 2_000,
		},
		Created: at(-time.Hour),
		State: jetstream.StreamState{
			Msgs:      6,
			Bytes:     1_500,
			FirstSeq:  5,
			FirstTime: at(-time.Minute),
			LastSeq:   10,
			LastTime:  at(-time.Second),
		},
		Cluster:   cluster,
		TimeStamp: stamp,
	})
	if err != nil {
		t.Fatalf("encode the answer: %v", err)
	}
	return natsjstest.Answer(payload)
}

func TestALeaderCutOffFromItsGroupIsNoReading(t *testing.T) {
	url := natsjstest.Start(t, 1).URLs()[0]
	tests := []struct {
		name    string
		args    natsjstest.Verdict
		within  time.Duration
		want    *tail.Reading
		wantErr error
	}{
		{
			name:   "a leader that sees its group",
			args:   infoAnswer(t, ledBy(time.Second), at(time.Second)),
			within: answerWithin,
			want: &tail.Reading{
				Partition:  1,
				TakenAt:    at(0),
				AnsweredIn: time.Second,
				ServerTime: at(time.Second),
				Created:    at(-time.Hour),
				First:      5,
				Last:       10,
				FirstTime:  at(-time.Minute),
				LastTime:   at(-time.Second),
				Messages:   6,
				Bytes:      1_500,
				MaxBytes:   2_000,
				Leader:     "n2",
			},
		},
		{
			name:    "a leader that sees nobody",
			args:    infoAnswer(t, ledBy(4*time.Second), at(time.Second)),
			within:  answerWithin,
			wantErr: natsjs.ErrNoQuorum,
		},
		{
			name:    "a node that knows no leader",
			args:    infoAnswer(t, &jetstream.ClusterInfo{}, at(time.Second)),
			within:  answerWithin,
			wantErr: natsjs.ErrNoLeader,
		},
		{
			name:    "an answer without the server time",
			args:    infoAnswer(t, ledBy(time.Second), time.Time{}),
			within:  answerWithin,
			wantErr: tail.ErrNoServerTime,
		},
		{
			name:    "no answer",
			args:    natsjstest.LoseReply(),
			within:  silentAttempt,
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy := natsjstest.StartProxy(t, url)
			var asked atomic.Int64
			proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
				if !strings.HasPrefix(frame.Subject, natsjstest.StreamInfoAPIPrefix+streamP1) {
					return natsjstest.Forward()
				}
				asked.Add(1)
				return tt.args
			})
			ctx, cancel := context.WithTimeout(t.Context(), tt.within)
			defer cancel()

			got, err := tail.Read(ctx, natsjstest.JetStream(t, proxy.URL()), natsjs.Topology{}, 1, &clocktest.Ticking{
				At:   at(-time.Second),
				Step: time.Second,
			})

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("reading (-want +got):\n%s", diff)
			}
			if asked.Load() != 1 {
				t.Errorf("asked %d times, want 1", asked.Load())
			}
		})
	}
}

func TestAReadingIsFreshForTwoSweeps(t *testing.T) {
	taken := &tail.Reading{
		TakenAt: at(0),
	}
	tests := []struct {
		name string
		args *tail.Reading
		now  time.Time
		want bool
	}{
		{
			name: "never taken",
			args: nil,
			now:  at(0),
			want: false,
		},
		{
			name: "one sweep missed",
			args: taken,
			now:  at(36 * time.Second),
			want: true,
		},
		{
			name: "exactly at the limit",
			args: taken,
			now:  at(60 * time.Second),
			want: true,
		},
		{
			name: "two sweeps missed",
			args: taken,
			now:  at(66 * time.Second),
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.args.Fresh(tt.now); got != tt.want {
				t.Errorf("fresh = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestTheFillOfAStreamWithoutALimitIsNotKnown(t *testing.T) {
	tests := []struct {
		name string
		args tail.Reading
		want selfalert.Measure
	}{
		{
			name: "three quarters",
			args: tail.Reading{
				Bytes:    1_500,
				MaxBytes: 2_000,
			},
			want: selfalert.Exactly(0.75),
		},
		{
			name: "no limit",
			args: tail.Reading{
				Bytes:    1_500,
				MaxBytes: -1,
			},
			want: selfalert.AtLeast(0),
		},
		{
			name: "a limit of zero",
			args: tail.Reading{
				Bytes: 1_500,
			},
			want: selfalert.AtLeast(0),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.Fill()); diff != "" {
				t.Errorf("fill (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPendingRecordsAreCountedFromTheFinishedPositionToTheTail(t *testing.T) {
	reading := &tail.Reading{
		Last: 10,
	}
	tests := []struct {
		name string
		args uint64
		want uint64
	}{
		{
			name: "three behind",
			args: 7,
			want: 3,
		},
		{
			name: "at the tail",
			args: 10,
			want: 0,
		},
		{
			name: "finished after the reading was taken",
			args: 12,
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := reading.Pending(tt.args); got != tt.want {
				t.Errorf("pending = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestARecordIsAgedByTheClockOfTheServer(t *testing.T) {
	reading := &tail.Reading{
		TakenAt:    at(0),
		ServerTime: at(time.Hour),
	}
	tests := []struct {
		name  string
		stamp time.Time
		now   time.Time
		want  time.Duration
	}{
		{
			name:  "the time since the stamp and the age of the reading",
			stamp: at(time.Hour - 3*time.Second),
			now:   at(6 * time.Second),
			want:  9 * time.Second,
		},
		{
			name:  "a record stamped after the reading",
			stamp: at(time.Hour + 3*time.Second),
			now:   at(6 * time.Second),
			want:  6 * time.Second,
		},
		{
			name:  "no stamp",
			stamp: time.Time{},
			now:   at(6 * time.Second),
			want:  selfalert.Unbounded,
		},
		{
			name:  "a reading too old to judge by",
			stamp: at(time.Hour - 3*time.Second),
			now:   at(61 * time.Second),
			want:  selfalert.Unbounded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, reading.RecordAge(tt.now, tt.stamp)); diff != "" {
				t.Errorf("age (-want +got):\n%s", diff)
			}
		})
	}
}
