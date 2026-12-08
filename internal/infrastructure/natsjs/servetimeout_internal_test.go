package natsjs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	urlConnectTimeout = 5 * time.Second
	threeURLs         = 3
)

type serveArgs struct {
	deadline  time.Duration
	cancelled bool
}

func TestEachURLGetsItsShareOfTheCallersDeadlineCappedByTheConnectTimeout(t *testing.T) {
	tests := []struct {
		name    string
		args    serveArgs
		want    time.Duration
		wantErr error
	}{
		{
			name: "without a deadline each URL gets the connect timeout",
			args: serveArgs{},
			want: urlConnectTimeout,
		},
		{
			name: "a short deadline is split evenly between the URLs",
			args: serveArgs{
				deadline: 9 * time.Second,
			},
			want: 3 * time.Second,
		},
		{
			name: "a long deadline still gives no URL more than the connect timeout",
			args: serveArgs{
				deadline: time.Minute,
			},
			want: urlConnectTimeout,
		},
		{
			name: "a deadline too short to split is exceeded before dialling",
			args: serveArgs{
				deadline: 2 * time.Nanosecond,
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "a cancelled caller is not dialled",
			args: serveArgs{
				deadline:  9 * time.Second,
				cancelled: true,
			},
			wantErr: context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := servingCaller(t.Context(), tt.args)
				defer cancel()
				got, err := serveTimeout(ctx, &settled{
					ConnOptions: ConnOptions{
						URLs:           make([]string, threeURLs),
						ConnectTimeout: urlConnectTimeout,
						Clock:          wallclock.System{},
					},
				})
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func servingCaller(parent context.Context, given serveArgs) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if given.deadline > 0 {
		ctx, cancel = context.WithTimeout(parent, given.deadline)
	}
	if given.cancelled {
		cancel()
	}
	return ctx, cancel
}
