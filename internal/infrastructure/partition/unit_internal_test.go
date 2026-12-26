package partition

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	otherHolder     = "other/1"
	resumedAfter    = 12
	resumedEpoch    = 4
	resumedAttempts = 2
)

var (
	errBucketSilent = errors.New("bucket does not answer")
	errDiscarded    = errors.New("checkpoint image corrupt")
)

func loggedUnit(t *testing.T, logs *logtest.Buffer) *unit {
	config := testConfig(t)
	config.Logger = logtest.Logger(logs)
	logger := config.Logger
	return newUnit(config, nil, nil, rolestack.NewLifecycle(logger))
}

func picked(t *testing.T, logs *logtest.Buffer, keys ...string) []map[string]any {
	return lo.Map(logs.Records(t), func(record map[string]any, _ int) map[string]any {
		return lo.PickByKeys(record, keys)
	})
}

func TestTheLeaseWaitNamesTheHolderOrTheLastError(t *testing.T) {
	held := fmt.Errorf("%w: %w", errLeaseWaiting, &lease.HeldError{
		Holder: otherHolder,
	})
	unreachable := fmt.Errorf("%w: %w", errLeaseWaiting, context.DeadlineExceeded)
	type args struct {
		attempts []error
	}
	tests := []struct {
		name    string
		args    args
		want    map[string]any
		wantErr error
	}{
		{
			name: "another processor holds it",
			args: args{
				attempts: []error{held},
			},
			want: map[string]any{
				"level":     logtest.LevelInfo,
				"partition": "p0",
				"holder":    otherHolder,
			},
		},
		{
			name: "the bucket does not answer",
			args: args{
				attempts: []error{unreachable},
			},
			want: map[string]any{
				"level":      logtest.LevelWarn,
				"partition":  "p0",
				"last_error": "partition lease not acquired within one attempt: context deadline exceeded",
			},
		},
		{
			name: "the bucket answers again with a holder",
			args: args{
				attempts: []error{unreachable, held},
			},
			want: map[string]any{
				"level":     logtest.LevelInfo,
				"partition": "p0",
				"holder":    otherHolder,
			},
		},
		{
			name: "the holder left and the bucket went silent",
			args: args{
				attempts: []error{held, unreachable},
			},
			want: map[string]any{
				"level":      logtest.LevelWarn,
				"partition":  "p0",
				"last_error": "partition lease not acquired within one attempt: context deadline exceeded",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			began := startedAt
			wait := newLeaseWait(began, "p0")
			for _, attempt := range tt.args.attempts {
				wait.attempted(attempt)
			}
			wait.Remind(t.Context(), logtest.Logger(logs), began.Add(2*rolestack.WaitReportPeriod))
			got := lo.PickByKeys(
				logs.Event(t, rolestack.EventStillWaiting),
				[]string{"level", "partition", "holder", "last_error"},
			)
			difftest.Assert(t, "reminder", tt.want, got)
		})
	}
}

func TestAWaitForTheLeaseRetriesOnlyWhatProvisionOrTheHolderCanEnd(t *testing.T) {
	type args struct {
		err      error
		canceled bool
	}
	type want struct {
		Waiting bool
		Paused  time.Duration
		Events  []string
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "an unprovisioned bucket pauses and warns once",
			args: args{
				err: lease.ErrNotProvisioned,
			},
			want: want{
				Waiting: true,
				Paused:  time.Second,
				Events:  []string{"lifecycle.state", "nats.streams_not_ready"},
			},
		},
		{
			name: "an unprovisioned bucket during a stop ends the wait",
			args: args{
				err:      lease.ErrNotProvisioned,
				canceled: true,
			},
			want: want{
				Waiting: true,
				Events:  []string{"lifecycle.state", "nats.streams_not_ready"},
			},
			wantErr: context.Canceled,
		},
		{
			name: "a lease held elsewhere is tried again at once",
			args: args{
				err: fmt.Errorf("%w: %w", errLeaseWaiting, &lease.HeldError{
					Holder: otherHolder,
				}),
			},
			want: want{
				Waiting: true,
			},
		},
		{
			name: "any other failure ends the wait",
			args: args{
				err: errBucketSilent,
			},
			want: want{
				Waiting: false,
			},
			wantErr: errBucketSilent,
		},
		{
			name: "an acquired lease ends the wait",
			args: args{},
			want: want{
				Waiting: false,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				partition := loggedUnit(t, logs)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tt.args.canceled {
					cancel()
				}
				began := time.Now()
				leases := newLeaseWait(began, partition.label)
				waiting, err := partition.waitedFor(ctx, leases, tt.args.err)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("waitedFor err = %v, want %v", err, tt.wantErr)
				}
				got := want{
					Waiting: waiting,
					Paused:  time.Since(began),
					Events:  logtest.Messages(logs.Records(t)),
				}
				difftest.Assert(t, "wait", tt.want, got)
			})
		})
	}
}

func TestTheResumeLineWarnsAboutADiscardOrAnUnusedRecovery(t *testing.T) {
	type args struct {
		cause    error
		recovery *processing.DiscardTarget
	}
	resumed := map[string]any{
		"level":     logtest.LevelInfo,
		"msg":       "lifecycle.feed_resumed",
		"partition": "p0",
		"after":     float64(resumedAfter),
		"epoch":     float64(resumedEpoch),
		"found":     true,
		"attempts":  float64(resumedAttempts),
	}
	tests := []struct {
		name    string
		args    args
		want    []map[string]any
		wantErr error
	}{
		{
			name: "a clean resume",
			args: args{},
			want: []map[string]any{resumed},
		},
		{
			name: "a discarded checkpoint",
			args: args{
				cause: errDiscarded,
				recovery: &processing.DiscardTarget{
					Checkpoint: testCheckpointName,
				},
			},
			want: []map[string]any{
				resumed,
				{
					"level":     logtest.LevelWarn,
					"msg":       "checkpoint.discarded",
					"partition": "p0",
					"cause":     errDiscarded.Error(),
				},
			},
		},
		{
			name: "a recovery target the resume did not need",
			args: args{
				recovery: &processing.DiscardTarget{
					Checkpoint: testCheckpointName,
				},
			},
			want: []map[string]any{
				resumed,
				{
					"level":     logtest.LevelWarn,
					"msg":       "checkpoint.recovery_unused",
					"partition": "p0",
					"target":    "discard:p0:" + testCheckpointName,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			partition := loggedUnit(t, logs)
			partition.config.Options.Recovery = tt.args.recovery
			partition.lease = &lease.Lease{
				Epoch: resumedEpoch,
			}
			partition.resumed = processing.Resumed{
				Staked: processing.Staked{
					After: processing.Position{
						Sequence: resumedAfter,
					},
				},
				Found:        true,
				Attempts:     resumedAttempts,
				DiscardCause: tt.args.cause,
			}
			partition.logResumed(t.Context())
			got := picked(t, logs, "level", "msg", "partition", "after", "epoch", "found", "attempts", "cause", "target")
			difftest.Assert(t, "lines", tt.want, got)
		})
	}
}

func TestTheStopLinesNameWhatWasLeft(t *testing.T) {
	logs := &logtest.Buffer{}
	partition := loggedUnit(t, logs)

	partition.logUnprocessed(t.Context(), &feed.Stats{
		DeliveredBatches: 9,
		Released:         4,
	})
	partition.logStoreStopped(t.Context(), &checkpoint.Stats{
		CommittedThrough: 7,
		Finals:           2,
		LeftAtStop:       3,
	})

	difftest.Assert(t, "lines", []map[string]any{
		{
			"msg":       "lifecycle.feed_unprocessed",
			"partition": "p0",
			"batches":   float64(5),
		},
		{
			"msg":               "checkpoint.stopped",
			"partition":         "p0",
			"committed_through": float64(7),
			"finals":            float64(2),
			"left_at_stop":      float64(3),
		},
	}, picked(t, logs, "msg", "partition", "batches", "committed_through", "finals", "left_at_stop"))
}

func TestTheRestoredGraphIsServedBeforeTheFirstRecord(t *testing.T) {
	builder := processingtest.NewBuilder(t)
	applyCalls(t, builder, 1, 1, telemetrytest.Epoch())

	served, err := restoredLife(t, builder).graph.Latest(t.Context())

	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	difftest.Assert(t, "nodes and edges served", []int{2, 1}, []int{len(served.Nodes), len(served.Edges)})
}

func TestARestoreFailsWhenItsGraphIsNotPublished(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	restoring := &unit{
		graph: &memgraph.Store{},
		resumed: processing.Resumed{
			Builder: processingtest.NewBuilder(t),
		},
	}

	err := restoring.publishGraph(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Errorf("publish the restored graph = %v, want %v", err, context.Canceled)
	}
}

func TestAPartitionThatOpenedNothingHandsNothingToClose(t *testing.T) {
	opened := newUnit(testConfig(t), nil, nil, nil).opened()
	difftest.Assert(t, "feed is nil", true, opened.Feed == nil)
	difftest.Assert(t, "store is nil", true, opened.Store == nil)
}

func TestAPartitionThatNeverStartedStopsWithNothingToDo(t *testing.T) {
	logs := &logtest.Buffer{}
	partition := loggedUnit(t, logs)
	for range 2 {
		if err := partition.Stop(t.Context()); err != nil {
			t.Errorf("stop = %v, want nil", err)
		}
	}
	difftest.Assert(t, "logs", "", logs.String())
}

func TestAPartitionTimesItsLeaseStoreAndFeedOnAMonotonicClock(t *testing.T) {
	partition := newUnit(testConfig(t), nil, nil, nil)
	type args struct {
		clock func() timeSource
	}
	tests := []struct {
		name    string
		args    args
		want    bool
		wantErr error
	}{
		{
			name: "lease and checkpoint store",
			args: args{
				clock: func() timeSource {
					return partition.clock
				},
			},
			want: true,
		},
		{
			name: "feed",
			args: args{
				clock: func() timeSource {
					return partition.config.feed(resumedEpoch, partition.clock).Clock
				},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := tt.args.clock().Now()
			difftest.Assert(t, "monotonic reading", tt.want, now != now.Round(0))
		})
	}
	difftest.Assert(t, "system clock", clock.System{}, partition.clock)
}

func TestAWaitForTheLeaseRemindsAtInfoAndAWaitForStreamsAtWarn(t *testing.T) {
	logs := &logtest.Buffer{}
	quiet := logtest.Logger(&logtest.Buffer{})
	streams := rolestack.NewStreamWait(rolestack.NoHint)
	streamwait.Waits(rolestack.NewLifecycle(quiet), quiet, clocktest.Fixed{
		At: startedAt,
	}).Keep(
		t.Context(),
		streams,
		streamwait.ReasonStreamsNotReady,
		errBucketSilent,
	)
	streams.Began, streams.Next = startedAt, startedAt
	reminded := startedAt.Add(2 * rolestack.WaitReportPeriod)
	for _, wait := range []*rolestack.Reminder{&newLeaseWait(startedAt, "p0").Reminder, &streams.Reminder} {
		wait.Remind(t.Context(), logtest.Logger(logs), reminded)
	}
	got := logtest.Picked(logs.All(t, rolestack.EventStillWaiting), "state", "level")
	want := []map[string]any{
		{
			"state": string(rolestack.StateWaitingLease),
			"level": logtest.LevelInfo,
		},
		{
			"state": string(rolestack.StateWaitingStreams),
			"level": logtest.LevelWarn,
		},
	}
	difftest.Assert(t, "reminders", want, got)
}
