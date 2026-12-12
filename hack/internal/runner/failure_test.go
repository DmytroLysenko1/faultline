package runner

import (
	"context"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
)

var errExited = errors.New("exit status 1")

func TestFailureOfKeepsASuccessAndNamesTheCauseOfAnEndedRun(t *testing.T) {
	tests := []struct {
		name    string
		ended   bool
		err     error
		want    string
		wantErr error
	}{
		{
			name:  "a run that succeeds as its deadline passes is a success",
			ended: true,
		},
		{
			name: "a run that succeeds in time is a success",
		},
		{
			name:    "a run its deadline ended carries the cause and the exit text",
			ended:   true,
			err:     errExited,
			want:    "context deadline exceeded: exit status 1",
			wantErr: context.DeadlineExceeded,
		},
		{
			name:    "a run that fails in time keeps its error",
			err:     errExited,
			want:    "exit status 1",
			wantErr: errExited,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, end := context.WithCancelCause(t.Context())
			defer end(nil)
			if tt.ended {
				end(context.DeadlineExceeded)
			}
			err := failureOf(ctx, tt.err)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, message(err)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func message(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
