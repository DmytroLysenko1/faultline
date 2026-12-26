package natsjs

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	heldDialURL   = "nats://127.0.0.1:4222"
	leaveAfter    = 50 * time.Millisecond
	shortHold     = 550 * time.Millisecond
	pastTheSettle = 2050 * time.Millisecond
	connectFor    = 5 * time.Second
	lateAccept    = 4 * time.Second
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
	hold        time.Duration
	cancelAfter time.Duration
	deadline    time.Duration
}

type abandonWant struct {
	EndedFirst bool
	Unsettled  bool
	Took       time.Duration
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
				hold:        shortHold,
				cancelAfter: leaveAfter,
				deadline:    time.Minute,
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
				hold:        pastTheSettle,
				cancelAfter: leaveAfter,
				deadline:    time.Minute,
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
				hold:        pastTheSettle,
				cancelAfter: time.Minute,
				deadline:    leaveAfter,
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
				ctx, cancel := context.WithTimeout(t.Context(), tt.args.deadline)
				defer cancel()
				stop := time.AfterFunc(tt.args.cancelAfter, cancel)
				defer stop.Stop()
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

type stuckStep int

const (
	stuckLookup stuckStep = iota
	stuckDial
	stuckGreeting
)

type stuckNetwork struct {
	step      stuckStep
	ends      atomic.Int64
	lastEnded atomic.Pointer[time.Time]
}

func (n *stuckNetwork) end() {
	now := time.Now()
	n.lastEnded.Store(&now)
	n.ends.Add(1)
}

func (n *stuckNetwork) LookupHost(ctx context.Context, host string) ([]string, error) {
	if n.step == stuckLookup {
		<-ctx.Done()
		n.end()
		return nil, ctx.Err()
	}
	return []string{host}, nil
}

func (n *stuckNetwork) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	if n.step == stuckDial {
		<-ctx.Done()
		n.end()
		return nil, ctx.Err()
	}
	if err := answerAfter(ctx, lateAccept); err != nil {
		return nil, err
	}
	near, _ := net.Pipe()
	return &reportedConn{
		Conn:   near,
		closed: n.end,
	}, nil
}

type reportedConn struct {
	net.Conn
	closed func()
}

func (c *reportedConn) Write(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	return c.Conn.Write(data)
}

func (c *reportedConn) Close() error {
	c.closed()
	return c.Conn.Close()
}

func TestAnAbandonedDialEndsWithItsConnectTimeouts(t *testing.T) {
	oneURL, twoURLs := []string{firstURL}, []string{firstURL, rewrittenURL}
	dialRoles := func(ctx context.Context, settings ConnSettings) error {
		_, err := Dial(ctx, settings)
		return err
	}
	passURLs := func(ctx context.Context, settings ConnSettings) error {
		_, err := DialEach(ctx, settings)
		return err
	}
	tests := []struct {
		name string
		args func(ctx context.Context, settings ConnSettings) error
		urls []string
		step stuckStep
		ends int64
		want time.Duration
	}{
		{
			name: "the url pass while the lookup never answers",
			args: passURLs,
			urls: twoURLs,
			step: stuckLookup,
			ends: 1,
			want: connectFor,
		},
		{
			name: "the url pass while the address never answers",
			args: passURLs,
			urls: twoURLs,
			step: stuckDial,
			ends: 1,
			want: connectFor,
		},
		{
			name: "the url pass while the server accepts late and never greets",
			args: passURLs,
			urls: twoURLs,
			step: stuckGreeting,
			ends: 1,
			want: lateAccept + connectFor,
		},
		{
			name: "the dial of the roles while the lookup never answers",
			args: dialRoles,
			urls: oneURL,
			step: stuckLookup,
			ends: 1,
			want: connectFor,
		},
		{
			name: "the dial of the roles goes through both urls",
			args: dialRoles,
			urls: twoURLs,
			step: stuckLookup,
			ends: 2,
			want: 2 * connectFor,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			creds := natsjstest.WriteCreds(t)
			synctest.Test(t, func(t *testing.T) {
				network := &stuckNetwork{
					step: tt.step,
				}
				settings, err := NewConnSettings(&ConnOptions{
					Name:           "abandoned-dial",
					URLs:           tt.urls,
					CredsFile:      creds,
					Clock:          wallclock.System{},
					ConnectTimeout: connectFor,
					Network:        network,
				})
				if err != nil {
					t.Fatalf("NewConnSettings: %v", err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				stop := time.AfterFunc(leaveAfter, cancel)
				defer stop.Stop()
				started := time.Now()

				dialErr := tt.args(ctx, settings)

				returned := time.Since(started)
				if !errors.Is(dialErr, context.Canceled) || returned != leaveAfter+closedCallbackWait {
					t.Errorf("the caller got %v after %s, want its cancel after the settle wait", dialErr, returned)
				}
				waittest.Eventually(t, "the abandoned dial leaves its last network call", func() bool {
					return network.ends.Load() >= tt.ends
				})
				difftest.Assert(t, "the abandoned dial ended after", tt.want, network.lastEnded.Load().Sub(started))
			})
		})
	}
}
