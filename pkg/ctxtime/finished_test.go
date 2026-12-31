package ctxtime_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	runBudget = time.Second
	quickRun  = runBudget / 2
	slowRun   = 2 * runBudget
	manyRuns  = 100
)

var errRunFailed = errors.New("run failed")

type endedWithTheRun struct{}

func (endedWithTheRun) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (endedWithTheRun) Done() <-chan struct{} {
	synctest.Wait()
	ended := make(chan struct{})
	close(ended)
	return ended
}

func (endedWithTheRun) Err() error {
	return context.DeadlineExceeded
}

func (endedWithTheRun) Value(any) any {
	return nil
}

func TestARunFinishesWithinItsContextOrIsLeftBehind(t *testing.T) {
	type runArgs struct {
		takes time.Duration
		err   error
	}
	tests := []struct {
		name    string
		args    runArgs
		want    bool
		wantErr error
	}{
		{
			name: "a quick clean run finishes",
			args: runArgs{
				takes: quickRun,
			},
			want: true,
		},
		{
			name: "a quick failing run finishes with its error",
			args: runArgs{
				takes: quickRun,
				err:   errRunFailed,
			},
			want:    true,
			wantErr: errRunFailed,
		},
		{
			name: "a slow run is left behind at the deadline",
			args: runArgs{
				takes: slowRun,
				err:   errRunFailed,
			},
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), runBudget)
				defer cancel()
				ended := make(chan struct{})

				finished, err := ctxtime.FinishedWithin(ctx, func() error {
					defer close(ended)
					held := time.NewTimer(tt.args.takes)
					defer held.Stop()
					<-held.C
					return tt.args.err
				})

				if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
					t.Fatalf("FinishedWithin = %v, want %v", err, tt.wantErr)
				}
				if diff := cmp.Diff(tt.want, finished); diff != "" {
					t.Errorf("finished (-want +got):\n%s", diff)
				}
				<-ended
				synctest.Wait()
			})
		})
	}
}

func TestARunThatEndsTogetherWithItsContextIsFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range manyRuns {
			finished, err := ctxtime.FinishedWithin(endedWithTheRun{}, func() error {
				return errRunFailed
			})
			if !finished || !errors.Is(err, errRunFailed) {
				t.Fatalf("FinishedWithin = %t, %v, want the finished run with %v", finished, err, errRunFailed)
			}
		}
	})
}
