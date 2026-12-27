package partition

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	storeFailsAfter = 1500 * time.Millisecond
	replayedThrough = 3
	replayPolls     = 3
	endedTogether   = 20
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

type replayingFeed struct {
	through uint64
	waits   int
}

func (f *replayingFeed) Replayed() (uint64, bool) {
	if f.waits > 0 {
		f.waits--
		return f.through, false
	}
	return f.through, true
}

func TestTheCatchUpWatchEndsWithTheStore(t *testing.T) {
	type args struct {
		feed       replayingFeed
		stopFirst  bool
		storeError error
	}
	type want struct {
		Elapsed  time.Duration
		Replayed []map[string]any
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
				feed: replayingFeed{
					through: replayedThrough,
					waits:   replayPolls,
				},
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
				feed: replayingFeed{
					through: replayedThrough,
				},
				storeError: errStoreFailed,
			},
			want: want{
				Elapsed: storeFailsAfter,
				Replayed: []map[string]any{
					{
						"partition":       partitionP0,
						"through":         3.0,
						"elapsed_seconds": 1.0,
					},
				},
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
					Store:  newEndingStore(storeFailsAfter, tt.args.storeError),
					Feed:   &tt.args.feed,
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
					Replayed: logtest.Picked(logs.All(t, eventFeedReplayed), "partition", "through", "elapsed_seconds"),
				}
				if diff := cmp.Diff(tt.want, got, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("watch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheReplayedLineIsWrittenOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		stop := make(chan struct{})
		time.AfterFunc(time.Minute, func() {
			close(stop)
		})
		watch := &catchUpWatch{
			Store: &endingStore{},
			Feed: &replayingFeed{
				through: replayedThrough,
				waits:   replayPolls,
			},
			Clock:  clock.System{},
			Logger: logtest.Logger(logs),
			Label:  partitionP0,
		}

		if err := watch.Run(t.Context(), stop); err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}

		got := logtest.Picked(logs.All(t, eventFeedReplayed), "partition", "through", "elapsed_seconds")
		want := []map[string]any{
			{
				"partition":       partitionP0,
				"through":         3.0,
				"elapsed_seconds": 4.0,
			},
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("replayed lines (-want +got):\n%s", diff)
		}
	})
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
