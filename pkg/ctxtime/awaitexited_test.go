package ctxtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	waitedComponent = "component"
	deadlineUnix    = 100
	givenNowUnix    = 97
)

type answeringWaiter struct {
	exited bool
	err    error
}

func (w answeringWaiter) Wait(context.Context, string) (bool, error) {
	return w.exited, w.err
}

func TestAwaitingAComponentAbandonsTheStepOnlyWhenItDidNotExit(t *testing.T) {
	tests := []struct {
		name    string
		args    answeringWaiter
		want    bool
		wantErr error
	}{
		{
			name: "a component that exited with an error hands the error on",
			args: answeringWaiter{
				exited: true,
				err:    errComponentFailed,
			},
			want:    true,
			wantErr: errComponentFailed,
		},
		{
			name:    "a component that did not exit abandons the step",
			args:    answeringWaiter{},
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ctxtime.AwaitExited(t.Context(), tt.args, waitedComponent)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("exited (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRemainingIsMeasuredFromTheGivenNowNotTheRuntimeClock(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(deadlineUnix, 0))
	defer cancel()

	left, bounded := ctxtime.Remaining(ctx, time.Unix(givenNowUnix, 0))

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
