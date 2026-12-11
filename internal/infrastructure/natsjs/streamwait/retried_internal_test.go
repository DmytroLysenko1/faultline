package streamwait

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	retriedReason = "bucket_missing"
	retriedPause  = 7 * time.Second
)

type retriedWant struct {
	Paused time.Duration
	Logged bool
}

func TestARetriedWaitPausesOnlyOnAReasonItKnows(t *testing.T) {
	tests := []struct {
		name    string
		waiting bool
		want    retriedWant
		wantErr error
	}{
		{
			name:    "a known reason is logged and pauses for the given time",
			waiting: true,
			want: retriedWant{
				Paused: retriedPause,
				Logged: true,
			},
		},
		{
			name:    "an unknown reason returns the error at once",
			wantErr: errOther,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got, err := runRetried(t, tt.waiting)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Retried = %v, want %v", err, tt.wantErr)
				}
				difftest.Assert(t, "retried", tt.want, got)
			})
		})
	}
}

func runRetried(t *testing.T, waiting bool) (retriedWant, error) {
	t.Helper()
	logs := &logtest.Buffer{}
	system := clock.System{}
	waits := rolestack.WaitLog{
		State:  rolestack.StateWaitingStreams,
		Prefix: "test.",
		Phases: rolestack.NewLifecycle(logtest.Logger(logs)),
		Logger: logtest.Logger(logs),
		Clock:  system,
	}
	reasonOf := func(error) (string, bool) {
		return retriedReason, waiting
	}
	began := system.Now()
	err := Retried(t.Context(), waits, rolestack.NewStreamWait(rolestack.NoHint), errOther, reasonOf, retriedPause)
	return retriedWant{
		Paused: system.Now().Sub(began),
		Logged: len(logs.All(t, "test."+retriedReason)) > 0,
	}, err
}
