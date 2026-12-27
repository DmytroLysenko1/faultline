package natsjs

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	leaveAfter = 50 * time.Millisecond
	connectFor = 5 * time.Second
	lateAccept = 4 * time.Second
)

type stuckStep int

const (
	stuckLookup stuckStep = iota
	stuckDial
	stuckGreeting
)

type stuckNetwork struct {
	step      stuckStep
	lingers   time.Duration
	lastEnded atomic.Pointer[time.Time]
}

func (n *stuckNetwork) end() {
	now := time.Now()
	n.lastEnded.Store(&now)
}

func (n *stuckNetwork) LookupHost(ctx context.Context, host string) ([]string, error) {
	if n.step == stuckLookup {
		<-ctx.Done()
		lingered := answerAfter(context.WithoutCancel(ctx), n.lingers)
		n.end()
		return nil, errors.Join(ctx.Err(), lingered)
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

func stuckSettings(t *testing.T, network *stuckNetwork, creds string, urls ...string) ConnSettings {
	t.Helper()
	settings, err := NewConnSettings(&ConnOptions{
		Name:           "abandoned-dial",
		URLs:           urls,
		CredsFile:      creds,
		Clock:          wallclock.System{},
		ConnectTimeout: connectFor,
		Network:        network,
	})
	if err != nil {
		t.Fatalf("NewConnSettings: %v", err)
	}
	return settings
}

func dialRoles(ctx context.Context, settings ConnSettings) error {
	_, err := Dial(ctx, settings)
	return err
}

func passURLs(ctx context.Context, settings ConnSettings) error {
	_, err := DialEach(ctx, settings)
	return err
}

func TestAnAbandonedDialEndsAtOnce(t *testing.T) {
	type dialing func(ctx context.Context, settings ConnSettings) error
	tests := []struct {
		name string
		args dialing
		step stuckStep
		want time.Duration
	}{
		{
			name: "the url pass while the lookup never answers",
			args: passURLs,
			step: stuckLookup,
			want: leaveAfter,
		},
		{
			name: "the url pass while the address never answers",
			args: passURLs,
			step: stuckDial,
			want: leaveAfter,
		},
		{
			name: "the url pass while the server never greets",
			args: passURLs,
			step: stuckGreeting,
			want: lateAccept + leaveAfter,
		},
		{
			name: "the dial of the roles while the lookup never answers",
			args: dialRoles,
			step: stuckLookup,
			want: leaveAfter,
		},
		{
			name: "the dial of the roles while the server never greets",
			args: dialRoles,
			step: stuckGreeting,
			want: lateAccept + leaveAfter,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			creds := natsjstest.WriteCreds(t)
			synctest.Test(t, func(t *testing.T) {
				network := &stuckNetwork{
					step: tt.step,
				}
				settings := stuckSettings(t, network, creds, firstURL, rewrittenURL)
				ctx, cancel := context.WithCancel(t.Context())
				stop := time.AfterFunc(tt.want, cancel)
				defer stop.Stop()
				started := time.Now()

				err := tt.args(ctx, settings)

				difftest.Assert(t, "the caller waited", tt.want, time.Since(started))
				if !errors.Is(err, context.Canceled) {
					t.Errorf("the dial = %v, want its cancel", err)
				}
				ended := network.lastEnded.Load()
				if ended == nil {
					t.Fatal("no call of the given network ended")
				}
				difftest.Assert(t, "the last network call ended after", tt.want, ended.Sub(started))
			})
		})
	}
}

func TestTheCallerLeavesAnAbandonedDialOnlyWhenItHasEnded(t *testing.T) {
	creds := natsjstest.WriteCreds(t)
	synctest.Test(t, func(t *testing.T) {
		network := &stuckNetwork{
			step:    stuckLookup,
			lingers: leaveAfter,
		}
		ctx, cancel := context.WithTimeout(t.Context(), leaveAfter)
		defer cancel()
		started := time.Now()

		err := dialRoles(ctx, stuckSettings(t, network, creds, firstURL))

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Dial = %v, want its deadline", err)
		}
		difftest.Assert(t, "the caller waited", 2*leaveAfter, time.Since(started))
	})
}

func TestAServerThatNeverGreetsIsWaitedForOneConnectTimeoutAfterItsAccept(t *testing.T) {
	creds := natsjstest.WriteCreds(t)
	synctest.Test(t, func(t *testing.T) {
		network := &stuckNetwork{
			step: stuckGreeting,
		}
		settings := stuckSettings(t, network, creds, firstURL)
		started := time.Now()

		report, err := DialEach(t.Context(), settings)

		if err != nil || len(report.Failures) != 1 {
			t.Fatalf("DialEach = %+v, %v, want the one silent url", report, err)
		}
		difftest.Assert(t, "reason", DialNoNATSGreeting, report.Failures[0].Reason)
		difftest.Assert(t, "the dial ended after", lateAccept+connectFor, time.Since(started))
	})
}
