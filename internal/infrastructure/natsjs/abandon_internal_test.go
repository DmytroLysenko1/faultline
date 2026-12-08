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
	cancelAfter   = 50 * time.Millisecond
	shortHold     = cancelAfter + closedCallbackWait/2
	pastTheSettle = cancelAfter + 2*closedCallbackWait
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

type abandonWant struct {
	EndedFirst bool
	Unsettled  bool
}

func TestACancelledDialReturnsOnlyAfterItsDialEndsWithinTheSettleWait(t *testing.T) {
	tests := []struct {
		name    string
		args    time.Duration
		want    abandonWant
		wantErr error
	}{
		{
			name: "the dial ends within the settle wait",
			args: shortHold,
			want: abandonWant{
				EndedFirst: true,
			},
			wantErr: context.Canceled,
		},
		{
			name: "the dial outlives the settle wait",
			args: pastTheSettle,
			want: abandonWant{
				Unsettled: true,
			},
			wantErr: context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dialer := &heldDialer{
					hold:  tt.args,
					ended: make(chan struct{}),
				}
				ctx, cancel := context.WithCancel(t.Context())
				stop := time.AfterFunc(cancelAfter, cancel)
				defer stop.Stop()
				settings := []nats.Option{
					nats.SetCustomDialer(dialer),
					nats.Timeout(pastTheSettle),
				}

				_, err := connectWith(ctx, heldDialURL, settings, nil)

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("connectWith = %v, want %v", err, tt.wantErr)
				}
				got := abandonWant{
					EndedFirst: endedBy(dialer.ended),
					Unsettled:  errors.Is(err, errDialUnsettled),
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
