package httpstop_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/httpstop"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	grace     = 2 * time.Second
	layerName = "http"
	component = "api"
)

var errClose = errors.New("close failed")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type stopped struct {
	Forced  bool
	Elapsed time.Duration
	Lines   []map[string]any
}

func stopOf(t *testing.T, soft func(ctx context.Context) error, hard func() error) stopped {
	t.Helper()
	logs := &logtest.Buffer{}
	began := time.Now()
	err := httpstop.StopAndAwait(t.Context(), runningOf(logs, soft, hard, rolestacktest.Idle()))
	if err != nil {
		t.Fatalf("stop = %v, want nil from an exited server", err)
	}
	lines := logtest.Picked(logs.All(t, rolestack.EventForcedStop), "layer", "error")
	return stopped{
		Forced:  len(lines) > 0,
		Elapsed: time.Since(began),
		Lines:   lines,
	}
}

func runningOf(
	logs *logtest.Buffer,
	soft func(ctx context.Context) error,
	hard func() error,
	waited *rolestacktest.Supervised,
) *httpstop.Running {
	return &httpstop.Running{
		Server: httpstop.Server{
			Soft:  soft,
			Hard:  hard,
			Grace: grace,
		},
		Supervisor: waited,
		Component:  component,
		Layer:      layerName,
		Logger:     logtest.Logger(logs),
	}
}

func waitsForDeadline(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestAServerThatStopsSoftlyIsNotForced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hardCalled := false
		got := stopOf(t, func(context.Context) error {
			return nil
		}, func() error {
			hardCalled = true
			return nil
		})
		difftest.Assert(t, "soft stop", stopped{}, got)
		if hardCalled {
			t.Errorf("a soft stop called the hard stop")
		}
	})
}

func TestAStuckSoftStopIsForcedWithinTheBudgetInOneLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := stopOf(t, waitsForDeadline, func() error {
			return errClose
		})
		want := stopped{
			Forced:  true,
			Elapsed: grace,
			Lines: []map[string]any{{
				"layer": layerName,
				"error": errors.Join(context.DeadlineExceeded, errClose).Error(),
			}},
		}
		difftest.Assert(t, "forced stop", want, got)
	})
}

func TestAHardStopThatBlocksDoesNotHoldTheStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		got := stopOf(t, waitsForDeadline, func() error {
			<-release
			return nil
		})
		close(release)
		synctest.Wait()
		want := stopped{
			Forced:  true,
			Elapsed: httpstop.StopBudget(grace),
			Lines: []map[string]any{{
				"layer": layerName,
				"error": errors.Join(context.DeadlineExceeded, httpstop.ErrHardStillRunning).Error(),
			}},
		}
		difftest.Assert(t, "blocked hard stop", want, got)
	})
}

func TestTheHardStopWaitOutlivesACanceledStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		hardDone := false
		logs := &logtest.Buffer{}
		err := httpstop.StopAndAwait(ctx, runningOf(logs, waitsForDeadline, func() error {
			time.Sleep(httpstop.CloseWait / 2)
			hardDone = true
			return nil
		}, rolestacktest.Idle()))
		forced := len(logs.All(t, rolestack.EventForcedStop))
		difftest.Assert(t, "forced lines, the hard stop finished", []any{1, true}, []any{forced, hardDone})
		if err != nil {
			t.Errorf("stop = %v, want nil from an exited server", err)
		}
	})
}

func TestTheHardStopWaitEndsAtTheStopDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), grace+httpstop.CloseWait/2)
		defer cancel()
		logs := &logtest.Buffer{}
		release := make(chan struct{})
		began := time.Now()
		err := httpstop.StopAndAwait(ctx, runningOf(logs, waitsForDeadline, func() error {
			<-release
			return nil
		}, rolestacktest.Idle()))
		waited := time.Since(began)
		close(release)
		synctest.Wait()
		lines := logtest.Picked(logs.All(t, rolestack.EventForcedStop), "error")
		difftest.Assert(t, "forced stop at the deadline", stopped{
			Elapsed: grace + httpstop.CloseWait/2,
			Lines: []map[string]any{{
				"error": errors.Join(context.DeadlineExceeded, httpstop.ErrHardStillRunning).Error(),
			}},
		}, stopped{
			Elapsed: waited,
			Lines:   lines,
		})
		if err != nil {
			t.Errorf("stop = %v, want nil from an exited server", err)
		}
	})
}

func TestAServerWhoseGoroutineOutlivesTheStopIsAbandonedWithoutAWarning(t *testing.T) {
	errServe := errors.New("serve failed")
	tests := []struct {
		name    string
		args    func(ctx context.Context) error
		want    string
		wantErr error
	}{
		{
			name:    "a stuck soft stop names its deadline as the only cause",
			args:    waitsForDeadline,
			want:    ctxtime.ErrStepAbandoned.Error() + ": " + context.DeadlineExceeded.Error(),
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "a clean soft stop leaves the abandonment alone",
			args: func(context.Context) error {
				return nil
			},
			want:    ctxtime.ErrStepAbandoned.Error(),
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				running := rolestacktest.Returns(false, errServe)
				err := httpstop.StopAndAwait(t.Context(), runningOf(logs, tt.args, func() error {
					return httpstop.ErrHardStillRunning
				}, running))
				if !errors.Is(err, ctxtime.ErrStepAbandoned) || !errors.Is(err, tt.wantErr) {
					t.Fatalf("stop = %v, want the abandoned step with %v", err, tt.wantErr)
				}
				lines := logtest.Picked(logs.All(t, rolestack.EventForcedStop), "error")
				difftest.Assert(t, "abandoned stop", []any{tt.want, []map[string]any(nil)}, []any{err.Error(), lines})
			})
		})
	}
}

func TestAnExitedServerReturnsItsOwnError(t *testing.T) {
	errServe := errors.New("serve failed")
	logs := &logtest.Buffer{}
	err := httpstop.StopAndAwait(t.Context(), runningOf(logs, func(context.Context) error {
		return nil
	}, nil, rolestacktest.Returns(true, errServe)))
	if !errors.Is(err, errServe) || errors.Is(err, ctxtime.ErrStepAbandoned) {
		t.Errorf("stop = %v, want only the server's own error", err)
	}
}

func TestABlockingStopEndsAtItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), grace)
		defer cancel()
		release := make(chan struct{})
		err := httpstop.Blocking(func() {
			<-release
		})(ctx)
		close(release)
		synctest.Wait()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("blocking stop = %v, want its deadline", err)
		}
		finished := httpstop.Blocking(func() {})(t.Context())
		if finished != nil {
			t.Errorf("blocking stop = %v, want nil once it returns", finished)
		}
	})
}
