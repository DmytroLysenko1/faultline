package natsjs

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
)

const (
	heldDialURL   = "nats://127.0.0.1:4222"
	leaveAfter    = 50 * time.Millisecond
	shortHold     = 550 * time.Millisecond
	pastTheSettle = 2050 * time.Millisecond
)

var errHeldDial = errors.New("held dial released")

type heldDialer struct {
	hold  time.Duration
	ended chan struct{}
}

func (d *heldDialer) Dial(string, string) (net.Conn, error) {
	hold := time.NewTimer(d.hold)
	defer hold.Stop()
	<-hold.C
	close(d.ended)
	return nil, errHeldDial
}

type abandonArgs struct {
	hold  time.Duration
	leave func(parent context.Context, after time.Duration) (context.Context, context.CancelFunc)
}

type abandonWant struct {
	EndedFirst bool
	Unsettled  bool
	Took       time.Duration
}

func cancelledAfter(parent context.Context, after time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	time.AfterFunc(after, cancel)
	return ctx, cancel
}

func TestAnAbandonedDialReturnsWhenItsDialEndsOrTheSettleWaitDoes(t *testing.T) {
	tests := []struct {
		name    string
		args    abandonArgs
		want    abandonWant
		wantErr error
	}{
		{
			name: "the dial ends within the settle wait",
			args: abandonArgs{
				hold:  shortHold,
				leave: cancelledAfter,
			},
			want: abandonWant{
				EndedFirst: true,
				Took:       550 * time.Millisecond,
			},
			wantErr: context.Canceled,
		},
		{
			name: "the dial outlives the settle wait",
			args: abandonArgs{
				hold:  pastTheSettle,
				leave: cancelledAfter,
			},
			want: abandonWant{
				Unsettled: true,
				Took:      1050 * time.Millisecond,
			},
			wantErr: context.Canceled,
		},
		{
			name: "the dial outlives the settle wait after the deadline",
			args: abandonArgs{
				hold:  pastTheSettle,
				leave: context.WithTimeout,
			},
			want: abandonWant{
				Unsettled: true,
				Took:      1050 * time.Millisecond,
			},
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dialer := &heldDialer{
					hold:  tt.args.hold,
					ended: make(chan struct{}),
				}
				ctx, cancel := tt.args.leave(t.Context(), leaveAfter)
				defer cancel()
				settings := []nats.Option{
					nats.SetCustomDialer(dialer),
					nats.Timeout(pastTheSettle),
				}
				started := time.Now()

				_, err := connectWith(ctx, heldDialURL, settings, nil)

				took := time.Since(started)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("connectWith = %v, want %v", err, tt.wantErr)
				}
				got := abandonWant{
					EndedFirst: endedBy(dialer.ended),
					Unsettled:  errors.Is(err, errDialUnsettled),
					Took:       took,
				}
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("abandoned dial (-want +got):\n%s", diff)
				}
				<-dialer.ended
				synctest.Wait()
			})
		})
	}
}

func endedBy(ended <-chan struct{}) bool {
	select {
	case <-ended:
		return true
	default:
		return false
	}
}
