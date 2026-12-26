package natsjs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func silentLink(t *testing.T, role string) *Link {
	t.Helper()
	options := &settled{
		Clock:  wallclock.System{},
		logger: slog.New(slog.DiscardHandler),
	}
	link, closed := newLink(role, "")
	link.NATS = natsjstest.ConnectSilent(t, slices.Concat(
		baseOptions(options, role, urlConnectTimeout, &link.wire),
		handlers(options, link, closed),
	)...).NATS
	return link
}

func silentLinks(t *testing.T) *Conn {
	t.Helper()
	return &Conn{
		Publish: silentLink(t, rolePublish),
		Feed:    silentLink(t, roleFeed),
		Control: silentLink(t, roleControl),
	}
}

func TestCloseWithAPublishInFlightEndsBeforeTheDrainTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentLinks(t)
		published := make(chan error, 1)
		go func() {
			_, err := conn.Publish.NATS.RequestWithContext(t.Context(), probedSubject, nil)
			published <- err
		}()
		synctest.Wait()
		started := time.Now()

		err := conn.Close(t.Context())

		if took := time.Since(started); err != nil || took >= 300*time.Millisecond {
			t.Errorf("Close = %v after %s, want nil before the drain times out at 300ms", err, took)
		}
		if publishErr := <-published; !errors.Is(publishErr, nats.ErrConnectionClosed) {
			t.Errorf("the publish in flight = %v, want it ended by the closed connection", publishErr)
		}
	})
}

func TestCloseGivesUpAtItsBudgetOnLinksThatNeverReportClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentLinks(t)
		conn.Publish.NATS.Close()
		conn.Feed.Closed = make(chan struct{})
		conn.Control.Closed = make(chan struct{})
		started := time.Now()

		err := conn.Close(t.Context())

		took := time.Since(started)
		want := []CutLink{
			{
				Role:   roleFeed,
				Reason: "nats did not end the connection in time",
			},
			{
				Role:   roleControl,
				Reason: "nats did not end the connection in time",
			},
		}
		difftest.Assert(t, "links closed by force", want, cutLinks(t, err))
		difftest.Assert(t, "time Close waits for its links", 500*time.Millisecond, took)
	})
}

func TestAStartThatFailedPastItsBudgetEndsItsLinksWithoutForce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := silentLinks(t)
		ctx, cancel := context.WithDeadline(t.Context(), time.Now())
		defer cancel()

		err := discard(ctx, conn.Links())

		difftest.Assert(t, "links closed by force", "", difftest.ErrText(err))
		if slices.ContainsFunc(conn.Links(), isOpen) {
			t.Error("a link of the failed start is still open")
		}
	})
}

func isOpen(link *Link) bool {
	return !link.reportedClosed()
}

func cutLinks(t *testing.T, closing error) []CutLink {
	t.Helper()
	forced, found := errors.AsType[*CutError](closing)
	if !found {
		t.Fatalf("Close = %v, want the links it closed by force", closing)
	}
	return forced.Links
}

const neverTimesUp = time.Hour

type pipeDial func(ctx context.Context) (net.Conn, error)

type pipeNetwork struct {
	first pipeDial
	later pipeDial
	dials atomic.Int64
}

func (n *pipeNetwork) LookupHost(_ context.Context, host string) ([]string, error) {
	return []string{host}, nil
}

func (n *pipeNetwork) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	if n.dials.Add(1) == 1 {
		return n.first(ctx)
	}
	return n.later(ctx)
}

type unboundedConn struct {
	net.Conn
}

func (c unboundedConn) SetWriteDeadline(time.Time) error {
	return nil
}

func servedBy(serve func(server net.Conn)) pipeDial {
	return func(context.Context) (net.Conn, error) {
		client, server := net.Pipe()
		go serve(server)
		return unboundedConn{
			Conn: client,
		}, nil
	}
}

func greetThenReadNothing(server net.Conn) {
	natsjstest.Greet(server)
}

func greetThenAnswerNothing(server net.Conn) {
	_, _ = io.Copy(io.Discard, natsjstest.Greet(server))
}

func acceptAndNeverGreet(net.Conn) {}

func dialUntilAbandoned(ctx context.Context) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func pipeLink(t *testing.T, role string, network *pipeNetwork) *Link {
	t.Helper()
	options := quietOptions()
	options.URLs = []string{"nats://127.0.0.1:4222"}
	options.ConnectTimeout = neverTimesUp
	options.Network = network
	link, err := connect(t.Context(), options, role)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	link.NATS.Opts.ReconnectWait = time.Millisecond
	return link
}

func pipeConn(t *testing.T, publish *pipeNetwork) *Conn {
	t.Helper()
	answered := func() *pipeNetwork {
		return &pipeNetwork{
			first: servedBy(greetThenAnswerNothing),
			later: dialUntilAbandoned,
		}
	}
	return &Conn{
		Publish: pipeLink(t, rolePublish, publish),
		Feed:    pipeLink(t, roleFeed, answered()),
		Control: pipeLink(t, roleControl, answered()),
	}
}

func TestCloseCutsALinkWhoseServerNeverAnswersTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(func() {
			synctest.Wait()
			natsjstest.DropTimersPooledInABubble()
		})
		conn := pipeConn(t, &pipeNetwork{
			first: servedBy(greetThenAnswerNothing),
			later: dialUntilAbandoned,
		})
		started := time.Now()

		err := conn.Close(t.Context())

		took := time.Since(started)
		want := []CutLink{
			{
				Role:   rolePublish,
				Reason: "nats did not end the connection in time",
			},
		}
		difftest.Assert(t, "links closed by force", want, cutLinks(t, err))
		difftest.Assert(t, "time before the cut", 350*time.Millisecond, took)
		if !conn.Publish.IsClosed() {
			t.Error("the publish link is still open after its cut")
		}
	})
}

func loseTheSocket(t *testing.T, link *Link, network *pipeNetwork) {
	t.Helper()
	if err := link.wire.conn.Close(); err != nil {
		t.Fatalf("close the socket: %v", err)
	}
	waittest.Eventually(t, "the link dials again", func() bool {
		return network.dials.Load() > 1
	})
}

func TestCloseCutsALinkThatHoldsTheLibraryLock(t *testing.T) {
	tests := []struct {
		name  string
		first pipeDial
		later pipeDial
		args  func(t *testing.T, link *Link, network *pipeNetwork)
		want  CutReason
	}{
		{
			name:  "a write that never ends",
			first: servedBy(greetThenReadNothing),
			later: dialUntilAbandoned,
			args: func(t *testing.T, link *Link, _ *pipeNetwork) {
				t.Helper()
				if err := link.NATS.Publish(fullSubject, nil); err != nil {
					t.Fatalf("Publish: %v", err)
				}
				waittest.Eventually(t, "the write is stuck", func() bool {
					return link.wire.conn.writing.Load() > 0
				})
			},
			want: "a write was stuck in the socket",
		},
		{
			name:  "a dial that never ends",
			first: servedBy(greetThenAnswerNothing),
			later: dialUntilAbandoned,
			args:  loseTheSocket,
			want:  "a dial was under way",
		},
		{
			name:  "a server that accepts and never greets",
			first: servedBy(greetThenAnswerNothing),
			later: servedBy(acceptAndNeverGreet),
			args:  loseTheSocket,
			want:  "nats did not end the connection in time",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, closing := range closings() {
				t.Run(name, func(t *testing.T) {
					network := &pipeNetwork{
						first: tt.first,
						later: tt.later,
					}
					conn := pipeConn(t, network)
					tt.args(t, conn.Publish, network)
					closed := make(chan error, 1)

					go func() {
						closed <- closing(t.Context(), conn)
					}()

					waittest.Eventually(t, "the close returns and every link is closed", func() bool {
						return len(closed) > 0 && !slices.ContainsFunc(conn.Links(), isOpen)
					})
					difftest.Assert(t, "first link closed by force", CutLink{
						Role:   rolePublish,
						Reason: tt.want,
					}, cutLinks(t, <-closed)[0])
				})
			}
		})
	}
}

func TestALinkAnswersWhetherItIsClosedWhileTheLibraryHoldsItsLock(t *testing.T) {
	network := &pipeNetwork{
		first: servedBy(greetThenAnswerNothing),
		later: dialUntilAbandoned,
	}
	conn := pipeConn(t, network)
	loseTheSocket(t, conn.Publish, network)
	answered := make(chan bool, 1)

	go func() {
		answered <- conn.Publish.IsClosed()
	}()

	waittest.Eventually(t, "the answer", func() bool {
		return len(answered) > 0
	})
	difftest.Assert(t, "closed while it dials", false, <-answered)
	if err := conn.Close(t.Context()); err != nil {
		cutLinks(t, err)
	}
}

func closings() map[string]func(ctx context.Context, conn *Conn) error {
	return map[string]func(ctx context.Context, conn *Conn) error{
		"at_a_stop": func(ctx context.Context, conn *Conn) error {
			return conn.Close(ctx)
		},
		"after_a_failed_start": func(ctx context.Context, conn *Conn) error {
			return discard(ctx, conn.Links())
		},
	}
}

func TestAWireNamesWhatItCut(t *testing.T) {
	tests := []struct {
		name string
		args pipeDial
		want error
	}{
		{
			name: "a dial that failed is over",
			args: func(context.Context) (net.Conn, error) {
				return nil, net.ErrClosed
			},
		},
		{
			name: "a socket that cannot be closed",
			args: func(context.Context) (net.Conn, error) {
				return &brokenConn{
					closeErr: errCloseBroken,
				}, nil
			},
			want: errCloseBroken,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			held := &wire{}
			dialer := cuttingDialer{
				wire: held,
				dialer: &pipeNetwork{
					first: tt.args,
				},
			}
			if conn, err := dialer.Dial("tcp", "cut:4222"); (conn == nil) != (err != nil) {
				t.Fatalf("Dial = %v, %v", conn, err)
			}

			reason, err := held.cut()

			difftest.Assert(t, "reason", CutUnanswered, reason)
			if !errors.Is(err, tt.want) {
				t.Errorf("cut = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAWireCutDuringADialKeepsNoSocket(t *testing.T) {
	held := &wire{}
	var closes atomic.Int64
	network := &pipeNetwork{
		first: func(context.Context) (net.Conn, error) {
			_, err := held.cut()
			client, _ := net.Pipe()
			return &reportedConn{
				Conn: client,
				closed: func() {
					closes.Add(1)
				},
			}, err
		},
		later: servedBy(greetThenReadNothing),
	}
	dialer := cuttingDialer{
		wire:   held,
		dialer: network,
	}

	_, during := dialer.Dial("tcp", "cut:4222")
	_, after := dialer.Dial("tcp", "cut:4222")

	difftest.Assert(t, "dials refused", []bool{true, true}, []bool{
		errors.Is(during, errWireCut),
		errors.Is(after, errWireCut),
	})
	difftest.Assert(t, "dials that reached the network", int64(1), network.dials.Load())
	difftest.Assert(t, "sockets closed", int64(1), closes.Load())
}

func TestALinkThatClosedBeforeItsEventsWereReadIsClosed(t *testing.T) {
	link, closed := newLink(rolePublish, "")
	open := link.IsClosed()
	close(closed)

	difftest.Assert(t, "closed before and after the report", []bool{false, true}, []bool{open, link.IsClosed()})
}
