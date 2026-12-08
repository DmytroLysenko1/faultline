package ctxtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	waitedComponent = "component"
	deadlineUnix    = 100
	givenNowUnix    = 97
)

type waitedKey struct{}

type answeringWaiter struct {
	exited bool
	err    error
	asked  []string
	marked []bool
}

func (w *answeringWaiter) Wait(ctx context.Context, name string) (bool, error) {
	w.asked = append(w.asked, name)
	w.marked = append(w.marked, ctx.Value(waitedKey{}) != nil)
	return w.exited, w.err
}

type awaited struct {
	Exited bool
	Asked  []string
	Marked []bool
}

func TestAwaitingAComponentAbandonsTheStepOnlyWhenItDidNotExit(t *testing.T) {
	tests := []struct {
		name    string
		args    *answeringWaiter
		want    awaited
		wantErr error
	}{
		{
			name: "a component that exited cleanly hands nothing on",
			args: &answeringWaiter{
				exited: true,
			},
			want: awaited{
				Exited: true,
				Asked:  []string{waitedComponent},
				Marked: []bool{true},
			},
		},
		{
			name: "a component that exited with an error hands the error on",
			args: &answeringWaiter{
				exited: true,
				err:    errComponentFailed,
			},
			want: awaited{
				Exited: true,
				Asked:  []string{waitedComponent},
				Marked: []bool{true},
			},
			wantErr: errComponentFailed,
		},
		{
			name: "a component that did not exit abandons the step",
			args: &answeringWaiter{},
			want: awaited{
				Asked:  []string{waitedComponent},
				Marked: []bool{true},
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), waitedKey{}, waitedComponent)
			exited, err := ctxtime.AwaitExited(ctx, tt.args, waitedComponent)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}

			got := awaited{
				Exited: exited,
				Asked:  tt.args.asked,
				Marked: tt.args.marked,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("await (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAwaitExitHandsOnTheErrorOrAbandonsTheStep(t *testing.T) {
	tests := []struct {
		name    string
		args    *answeringWaiter
		wantErr error
	}{
		{
			name: "exited clean",
			args: &answeringWaiter{
				exited: true,
			},
		},
		{
			name: "exited with an error",
			args: &answeringWaiter{
				exited: true,
				err:    errComponentFailed,
			},
			wantErr: errComponentFailed,
		},
		{
			name: "still running with an error",
			args: &answeringWaiter{
				err: errComponentFailed,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ctxtime.AwaitExit(t.Context(), tt.args, waitedComponent)
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("AwaitExit = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, ctxtime.ErrStepAbandoned) && errors.Is(err, errComponentFailed) {
				t.Fatalf("AwaitExit = %v carries both the abandonment and the component error", err)
			}
		})
	}
}

func TestRemainingIsMeasuredFromTheGivenNowNotTheRuntimeClock(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(deadlineUnix, 0))
	defer cancel()

	left, bounded := ctxtime.Remaining(ctx, clocktest.Fixed{
		At: time.Unix(givenNowUnix, 0),
	})

	expected := want{
		Left:    (deadlineUnix - givenNowUnix) * time.Second,
		Bounded: true,
	}
	got := want{
		Left:    left,
		Bounded: bounded,
	}
	if diff := cmp.Diff(expected, got); diff != "" {
		t.Errorf("remaining (-want +got):\n%s", diff)
	}
}
