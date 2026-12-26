package partition

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	storeFailsAfter  = 1500 * time.Millisecond
	feedCaughtUpRead = 3
	endedTogether    = 20
)

var errStoreFailed = errors.New("checkpoint store failed")

type endingStore struct {
	done chan struct{}
	err  error
}

func newEndingStore(after time.Duration, err error) *endingStore {
	store := &endingStore{
		done: make(chan struct{}),
		err:  err,
	}
	time.AfterFunc(after, func() {
		close(store.done)
	})
	return store
}

func (s *endingStore) Done() <-chan struct{} {
	return s.done
}

func (s *endingStore) Err() error {
	return s.err
}

type fixedFeed struct {
	stats feed.Stats
}

func (f *fixedFeed) Stats() feed.Stats {
	return f.stats
}

func TestTheCatchUpWatchEndsWithTheStore(t *testing.T) {
	type args struct {
		stats      feed.Stats
		stopFirst  bool
		storeError error
	}
	type want struct {
		Elapsed  time.Duration
		CaughtUp int
	}
	tests := []struct {
		name    string
		args    args
		want    want
		wantErr error
	}{
		{
			name: "a store failing while the feed catches up ends the watch at the failure",
			args: args{
				storeError: errStoreFailed,
			},
			want: want{
				Elapsed: storeFailsAfter,
			},
			wantErr: errStoreFailed,
		},
		{
			name: "a store failing after the feed caught up ends the watch at the failure",
			args: args{
				stats: feed.Stats{
					Read: feedCaughtUpRead,
				},
				storeError: errStoreFailed,
			},
			want: want{
				Elapsed:  storeFailsAfter,
				CaughtUp: 1,
			},
			wantErr: errStoreFailed,
		},
		{
			name: "a store ending after the stop is not a failure",
			args: args{
				stopFirst:  true,
				storeError: errStoreFailed,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				stop := make(chan struct{})
				if tt.args.stopFirst {
					close(stop)
				}
				watch := &catchUpWatch{
					Store: newEndingStore(storeFailsAfter, tt.args.storeError),
					Feed: &fixedFeed{
						stats: tt.args.stats,
					},
					Clock:  clock.System{},
					Logger: logtest.Logger(logs),
					Label:  partitionP0,
				}
				began := time.Now()
				err := watch.Run(t.Context(), stop)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Run = %v, want %v", err, tt.wantErr)
				}
				got := want{
					Elapsed:  time.Since(began),
					CaughtUp: len(logs.All(t, eventFeedCaughtUp)),
				}
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("watch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheCaughtUpLineSaysHowLongTheFeedTook(t *testing.T) {
	logs := &logtest.Buffer{}
	watch := &catchUpWatch{
		Feed: &fixedFeed{
			stats: feed.Stats{
				Read: feedCaughtUpRead,
			},
		},
		Clock:  clocktest.NewManual(startedAt.Add(42500 * time.Millisecond)),
		Logger: logtest.Logger(logs),
		Label:  partitionP0,
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()

	watch.awaitCatchUp(t.Context(), ticker, startedAt)

	difftest.Assert(t, "lines", []map[string]any{
		{
			"partition":       "p0",
			"elapsed_seconds": 42.5,
		},
	}, logtest.Picked(logs.All(t, eventFeedCaughtUp), "partition", "elapsed_seconds"))
}

func TestAStoreEndedTogetherWithTheStopIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ended := make(chan struct{})
		close(ended)
		watch := &catchUpWatch{
			Store: &endingStore{
				done: ended,
				err:  errStoreFailed,
			},
			Clock: clock.System{},
		}
		for attempt := range endedTogether {
			if err := watch.Run(t.Context(), ended); err != nil {
				t.Fatalf("attempt %d: Run = %v, want nil", attempt, err)
			}
		}
	})
}
