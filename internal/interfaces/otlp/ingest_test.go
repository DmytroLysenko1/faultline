package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/net/http2"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	drainPatience = time.Second
	watchRounds   = 100
	exposedHost   = "0.0.0.0"
	grpcPortName  = "grpc port"
	httpPortName  = "http port"
	brokenChunk   = "not a chunk size\r\n"

	serverErrorLines = 3

	refusedHeaderAnswer = "HTTP/1.1 431 "
)

type running struct {
	done chan struct{}
	err  error
}

func start(run func() error) *running {
	started := &running{
		done: make(chan struct{}),
	}
	go func() {
		defer close(started.done)
		started.err = run()
	}()
	return started
}

func (r *running) ended() bool {
	return closedNow(r.done)
}

func (r *running) result() error {
	<-r.done
	return r.err
}

type servedIngest struct {
	*Ingest
	grpcPort limitedPort
	httpPort limitedPort
	httpDialer
	grpcServe *running
	httpServe *running
}

func serveIngest(t *testing.T, setup portSetup) servedIngest {
	t.Helper()
	return serveIngestUnder(t.Context(), t, setup)
}

func serveIngestUnder(ctx context.Context, t *testing.T, setup portSetup) servedIngest {
	t.Helper()
	grpcInner := otlptest.ListenInMemory(listenerBufferBytes)
	httpInner := newPipeListener()
	limits := ConnectionLimits(setup.maxConnections)
	grpcListener := otlptest.Limited(t, grpcInner, limits, wallclock.System{})
	httpListener := otlptest.Limited(t, httpInner, limits, wallclock.System{})
	certificate, trusting := transportOf(t, setup.secure)
	received := ingestOn(ctx, t, setup, Guards{
		Certificate: certificate,
		GRPC:        grpcListener,
		HTTP:        httpListener,
	})
	dialer := httpDialer{
		inner:    httpInner,
		trusting: trusting,
	}
	served := servedIngest{
		Ingest:     received,
		httpDialer: dialer,
		grpcPort: limitedPort{
			listener: grpcListener,
			dial: func(t *testing.T) portClient {
				t.Helper()
				return dialGRPC(t, grpcInner, trusting)
			},
		},
		httpPort: limitedPort{
			listener: httpListener,
			dial:     dialer.dialAny,
		},
		grpcServe: start(received.ServeGRPC),
		httpServe: start(received.ServeHTTP),
	}
	stopAtTheEnd(t, received, served.grpcServe, served.httpServe)
	return served
}

func stopAtTheEnd(t *testing.T, received closer, grpcServe, httpServe *running) {
	t.Helper()
	t.Cleanup(func() {
		if err := errors.Join(received.Close(), grpcServe.result(), httpServe.result()); err != nil {
			t.Errorf("stop the ingest: %v", err)
		}
	})
}

func ingestOn(ctx context.Context, t *testing.T, setup portSetup, ports Guards) *Ingest {
	t.Helper()
	options := DefaultOptions(slog.New(setup.logs), wallclock.System{})
	ports.Tap = NewTap(setup.authenticator, options)
	ports.Admission = otlptest.Gate(t, setup.admission)
	return builtIngest(ctx, t, setup.acceptor, ports, options)
}

func builtIngest(ctx context.Context, t *testing.T, acceptor spanAcceptor, guards Guards, options Options) *Ingest {
	t.Helper()
	received, err := NewIngest(ctx, acceptor, guards, options)
	if err != nil {
		t.Fatalf("NewIngest: %v", err)
	}
	return received
}

type namedPort struct {
	limitedPort
	name string
}

func (s servedIngest) ports() []namedPort {
	return []namedPort{
		{
			name:        grpcPortName,
			limitedPort: s.grpcPort,
		},
		{
			name:        httpPortName,
			limitedPort: s.httpPort,
		},
	}
}

func (s servedIngest) port(name string) limitedPort {
	if name == grpcPortName {
		return s.grpcPort
	}
	return s.httpPort
}

func (s servedIngest) newcomers(t *testing.T, authorization string) map[string]exportVerdict {
	t.Helper()
	verdicts := map[string]exportVerdict{}
	for _, port := range s.ports() {
		verdicts[port.name] = port.newcomer(t, authorization)
	}
	return verdicts
}

func (s servedIngest) parkOnEachPort(t *testing.T, acceptor *parkingAcceptor, authorization string) map[string]<-chan exportVerdict {
	t.Helper()
	parked := map[string]<-chan exportVerdict{}
	for _, port := range s.ports() {
		parked[port.name] = acceptor.park(t, port.dial(t), authorization)
	}
	return parked
}

func (s servedIngest) shutdownWithin(patience time.Duration) *running {
	return start(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		return s.Shutdown(ctx)
	})
}

func verdictsOf(parked map[string]<-chan exportVerdict) map[string]exportVerdict {
	verdicts := map[string]exportVerdict{}
	for name, verdict := range parked {
		verdicts[name] = <-verdict
	}
	return verdicts
}

func onEachPort(verdict exportVerdict) map[string]exportVerdict {
	return map[string]exportVerdict{
		grpcPortName: verdict,
		httpPortName: verdict,
	}
}

func tokenNamed(letter string) string {
	return bearerOf(otlptest.TokenOf(strings.Repeat(letter, credential.IDLength)))
}

func TestHTTPAndGRPCShareTenSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		var parked []map[string]<-chan exportVerdict
		for _, letter := range []string{"a", "b", "c", "d", "e"} {
			parked = append(parked, served.parkOnEachPort(t, acceptor, tokenNamed(letter)))
		}
		full := served.newcomers(t, tokenNamed("f"))
		close(acceptor.release)
		for _, pair := range parked {
			if diff := cmp.Diff(onEachPort(exportAccepted), verdictsOf(pair)); diff != "" {
				t.Errorf("an export holding one of the ten slots (-want +got):\n%s", diff)
			}
		}
		if diff := cmp.Diff(onEachPort(exportThrottled), full); diff != "" {
			t.Errorf("an eleventh export (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(onEachPort(exportAccepted), served.newcomers(t, tokenNamed("f"))); diff != "" {
			t.Errorf("an export once the slots are free (-want +got):\n%s", diff)
		}
	})
}

func TestATokenCannotDoubleItsShareAcrossPorts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		greedy, modest := tokenNamed("a"), tokenNamed("b")
		mustAccept(t, served.grpcPort.dial(t), modest)
		inFlight := []<-chan exportVerdict{
			acceptor.park(t, served.grpcPort.dial(t), greedy),
			acceptor.park(t, served.grpcPort.dial(t), greedy),
			acceptor.park(t, served.grpcPort.dial(t), greedy),
			acceptor.park(t, served.httpPort.dial(t), greedy),
			acceptor.park(t, served.httpPort.dial(t), greedy),
		}
		overShare := served.newcomers(t, greedy)
		others := served.newcomers(t, modest)
		close(acceptor.release)
		for _, verdict := range inFlight {
			if got := <-verdict; got != exportAccepted {
				t.Errorf("an export within the share was %s, want it %s", got, exportAccepted)
			}
		}
		if diff := cmp.Diff(onEachPort(exportThrottled), overShare); diff != "" {
			t.Errorf("a token with three exports on one port and two on the other (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(onEachPort(exportAccepted), others); diff != "" {
			t.Errorf("another token beside it (-want +got):\n%s", diff)
		}
	})
}

type drainOutcome struct {
	Shutdown  error
	Stopped   bool
	Fatal     error
	Exports   map[string]exportVerdict
	GRPCServe error
	HTTPServe error
}

func TestShutdownClosesBothServersWithinItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		parked := served.parkOnEachPort(t, acceptor, bearerOf(otlptest.Token))
		draining := served.shutdownWithin(StopGrace)
		if draining.ended() {
			t.Error("Shutdown returned beside exports in flight")
		}
		close(acceptor.release)
		got := drainOutcome{
			Exports:   verdictsOf(parked),
			Shutdown:  draining.result(),
			Stopped:   closedNow(served.stopped),
			Fatal:     served.WatchFatal(),
			GRPCServe: served.grpcServe.result(),
			HTTPServe: served.httpServe.result(),
		}
		want := drainOutcome{
			Exports: onEachPort(exportAccepted),
			Stopped: true,
		}
		if diff := cmp.Diff(want, got, cmpopts.EquateErrors()); diff != "" {
			t.Errorf("a drain whose exports finish in time (-want +got):\n%s", diff)
		}
		if err := errors.Join(served.Close(), served.Close(), served.Shutdown(t.Context())); err != nil {
			t.Errorf("stopping a stopped ingest = %v, want nil", err)
		}
	})
}

func TestShutdownReportsABodyHeldPastItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		served := serveIngest(t, portFor(MaxMaxConnections, acceptingAll))
		held := served.dialHTTP(t)
		stream := exportOf(t).encoded()
		held.sendBytes(stream[:len(stream)-unsentTailBytes])
		synctest.Wait()
		got := drainOutcome{
			Shutdown: served.shutdownWithin(drainPatience).result(),
			Stopped:  closedNow(served.stopped),
		}
		want := drainOutcome{
			Shutdown: context.DeadlineExceeded,
		}
		if diff := cmp.Diff(want, got, cmpopts.EquateErrors()); diff != "" {
			t.Errorf("a drain beside a held body (-want +got):\n%s", diff)
		}
		if err := served.Close(); err != nil {
			t.Errorf("Close = %v, want nil", err)
		}
		if verdict := <-held.verdict(); verdict == exportAccepted {
			t.Error("the held export was accepted, want no answer 200")
		}
		if !closedNow(served.stopped) {
			t.Error("the ingest is not stopped after Close")
		}
	})
}

type liveAcceptor struct {
	live    atomic.Int64
	ignores bool
	release chan struct{}
}

func (a *liveAcceptor) accept(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
	a.live.Add(1)
	defer a.live.Add(-1)
	if a.ignores {
		<-a.release
		return ingest.AcceptResult{}, nil
	}
	select {
	case <-a.release:
		return ingest.AcceptResult{}, nil
	case <-ctx.Done():
		return ingest.AcceptResult{}, ctx.Err()
	}
}

func newLiveAcceptor() *liveAcceptor {
	return &liveAcceptor{
		release: make(chan struct{}),
	}
}

func (a *liveAcceptor) admitOnEachPort(t *testing.T, served servedIngest) map[string]<-chan exportVerdict {
	t.Helper()
	inFlight := map[string]<-chan exportVerdict{}
	for _, port := range served.ports() {
		inFlight[port.name] = port.dial(t).start(t, bearerOf(otlptest.Token))
	}
	synctest.Wait()
	if live := a.live.Load(); live != int64(len(inFlight)) {
		t.Fatalf("%d exports in flight, want %d", live, len(inFlight))
	}
	return inFlight
}

func TestNoHandlerOutlivesDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newLiveAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		inFlight := acceptor.admitOnEachPort(t, served)
		time.AfterFunc(drainPatience, func() {
			close(acceptor.release)
		})
		err := served.Shutdown(t.Context())
		if live := acceptor.live.Load(); err != nil || live != 0 {
			t.Errorf("Shutdown = %v with %d handlers alive, want nil and none", err, live)
		}
		if diff := cmp.Diff(onEachPort(exportAccepted), verdictsOf(inFlight)); diff != "" {
			t.Errorf("the drained exports (-want +got):\n%s", diff)
		}
	})
}

func TestForcedDrainWhileGracefulStopStillWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newLiveAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		acceptor.admitOnEachPort(t, served)
		if err := served.shutdownWithin(drainPatience).result(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown = %v, want its deadline", err)
		}
		if live := acceptor.live.Load(); live != 2 {
			t.Fatalf("%d handlers alive after the drain gave up, want 2", live)
		}
		err := served.Close()
		if live := acceptor.live.Load(); err != nil || live != 0 {
			t.Errorf("Close = %v with %d handlers alive, want nil and none", err, live)
		}
	})
}

func TestCloseCancelsAnHTTPHandlerItsConnectionCannotReach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newLiveAcceptor()
		served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
		t.Cleanup(func() {
			close(acceptor.release)
		})
		client := served.dialHTTP(t)
		for range 2 {
			client.send(exportOf(t))
			synctest.Wait()
		}
		if live := acceptor.live.Load(); live != 1 {
			t.Fatalf("%d handlers alive with a second request behind the first, want 1", live)
		}
		ended := start(served.Close).ended()
		if live := acceptor.live.Load(); !ended || live != 0 {
			t.Errorf("Close ended %t with %d handlers alive, want true and none", ended, live)
		}
	})
}

type unreadConn struct {
	net.Conn
	writing        atomic.Bool
	missedDeadline atomic.Bool
	closed         chan struct{}
	closing        sync.Once
}

func (c *unreadConn) Write(p []byte) (int, error) {
	c.writing.Store(true)
	defer c.writing.Store(false)
	n, err := c.Conn.Write(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		c.missedDeadline.Store(true)
	}
	return n, err
}

func (c *unreadConn) Close() error {
	c.closing.Do(func() {
		close(c.closed)
	})
	return c.Conn.Close()
}

type unreadListener struct {
	*pipeListener
	accepted chan *unreadConn
}

func newUnreadListener() unreadListener {
	return unreadListener{
		pipeListener: newPipeListener(),
		accepted:     make(chan *unreadConn, 1),
	}
}

func (l unreadListener) Accept() (net.Conn, error) {
	conn, err := l.pipeListener.Accept()
	if err != nil {
		return nil, err
	}
	unread := &unreadConn{
		Conn:   conn,
		closed: make(chan struct{}),
	}
	l.accepted <- unread
	return unread, nil
}

type unreadGoodbyeCase struct {
	name     string
	port     string
	protocol applicationProtocol
	reach    func(t *testing.T, client net.Conn, server *unreadConn, authenticating <-chan struct{})
}

func leaveTheGoodbyeAfterARefusalUnread(t *testing.T, client net.Conn, server *unreadConn, _ <-chan struct{}) {
	t.Helper()
	raw := newRawClient(t, client)
	raw.sendBytes([]byte("GET / HTTP/1.1\r\nHost: otlp\r\n" + strings.Repeat("a: b\r\n", maxHeaderValues+1) + "\r\n"))
	answered := make([]byte, len(refusedHeaderAnswer))
	if _, err := io.ReadFull(client, answered); err != nil || string(answered) != refusedHeaderAnswer {
		t.Fatalf("the refusal = %q, %v, want %q", answered, err, refusedHeaderAnswer)
	}
	waittest.Eventually(t, "the server writes its goodbye", server.writing.Load)
}

func leaveTheRequestAuthenticating(t *testing.T, client net.Conn, _ *unreadConn, authenticating <-chan struct{}) {
	t.Helper()
	newRawClient(t, client).sendBytes(exportOf(t).encoded())
	<-authenticating
}

func leaveTheSettingsAcknowledged(t *testing.T, client net.Conn, _ *unreadConn, _ <-chan struct{}) {
	t.Helper()
	t.Cleanup(func() {
		if err := client.Close(); err != nil && !closedByThePeer(err) {
			t.Errorf("close the client conn: %v", err)
		}
	})
	framer := http2.NewFramer(client, client)
	if _, err := framer.ReadFrame(); err != nil {
		t.Fatalf("read the settings of the server: %v", err)
	}
	if _, err := io.WriteString(client, http2.ClientPreface); err != nil {
		t.Fatalf("preface: %v", err)
	}
	if err := framer.WriteSettings(); err != nil {
		t.Fatalf("settings: %v", err)
	}
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			t.Fatalf("read until the settings are acknowledged: %v", err)
		}
		if settings, ok := frame.(*http2.SettingsFrame); ok && settings.IsAck() {
			return
		}
	}
}

func unreadGoodbyeCases() []unreadGoodbyeCase {
	return []unreadGoodbyeCase{
		{
			name:     "http after a refused header",
			port:     httpPortName,
			protocol: http1Protocol,
			reach:    leaveTheGoodbyeAfterARefusalUnread,
		},
		{
			name:     "http inside authentication",
			port:     httpPortName,
			protocol: http1Protocol,
			reach:    leaveTheRequestAuthenticating,
		},
		{
			name:     "grpc between streams",
			port:     grpcPortName,
			protocol: http2Protocol,
			reach:    leaveTheSettingsAcknowledged,
		},
	}
}

func TestAnUnreadGoodbyeDoesNotHoldTheHardStop(t *testing.T) {
	for _, test := range unreadGoodbyeCases() {
		t.Run(test.name, func(t *testing.T) {
			listeners := map[string]unreadListener{
				grpcPortName: newUnreadListener(),
				httpPortName: newUnreadListener(),
			}
			port := listeners[test.port]
			authenticating := make(chan struct{})
			var server *unreadConn
			setup := portFor(1, acceptingAll)
			setup.authenticator = otlptest.AuthenticatorFunc(func(ctx context.Context, _ string) (ingestauth.Principal, error) {
				close(authenticating)
				<-server.closed
				return ingestauth.Principal{}, ctx.Err()
			})
			certificate, trusting := transportOf(t, true)
			trusting.NextProtos = []string{test.protocol.String()}
			limits := ConnectionLimits(setup.maxConnections)
			received := ingestOn(t.Context(), t, setup, Guards{
				Certificate: certificate,
				GRPC:        otlptest.Limited(t, listeners[grpcPortName], limits, wallclock.System{}),
				HTTP:        otlptest.Limited(t, listeners[httpPortName], limits, wallclock.System{}),
			})
			var finished atomic.Bool
			received.httpServer.ConnState = func(_ net.Conn, state http.ConnState) {
				finished.Store(state == http.StateClosed)
			}
			serving := []*running{start(received.ServeGRPC), start(received.ServeHTTP)}
			client := tls.Client(port.connect(t), trusting)
			server = <-port.accepted
			if err := client.HandshakeContext(t.Context()); err != nil {
				t.Fatalf("handshake: %v", err)
			}
			test.reach(t, client, server, authenticating)
			if err := errors.Join(received.Close(), serving[0].result(), serving[1].result()); err != nil {
				t.Errorf("Close with an unread goodbye = %v, want nil", err)
			}
			if server.missedDeadline.Load() {
				t.Error("the hard stop waited until the goodbye ran into its write deadline")
			}
			if test.port == httpPortName {
				waittest.Eventually(t, "the http server finishes the connection", finished.Load)
			}
		})
	}
}

func TestAHandlerIgnoringItsContextOutlivesClose(t *testing.T) {
	for _, name := range []string{grpcPortName, httpPortName} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newLiveAcceptor()
				acceptor.ignores = true
				served := serveIngest(t, portFor(MaxMaxConnections, acceptor.accept))
				served.port(name).dial(t).start(t, bearerOf(otlptest.Token))
				synctest.Wait()
				if err := served.shutdownWithin(drainPatience).result(); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Shutdown = %v, want its deadline", err)
				}
				closing := start(served.Close)
				watching := start(served.WatchFatal)
				if closing.ended() || watching.ended() {
					t.Errorf("a live handler: Close ended %t, WatchFatal ended %t, want neither", closing.ended(), watching.ended())
				}
				close(acceptor.release)
				if err := errors.Join(closing.result(), watching.result()); err != nil {
					t.Errorf("Close and WatchFatal after the handler returned = %v, want nil", err)
				}
			})
		})
	}
}

func TestCancellingTheParentDoesNotCancelInFlightRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		acceptor := newLiveAcceptor()
		parent, cancel := context.WithCancel(t.Context())
		served := serveIngestUnder(parent, t, portFor(MaxMaxConnections, acceptor.accept))
		inFlight := acceptor.admitOnEachPort(t, served)
		cancel()
		synctest.Wait()
		close(acceptor.release)
		if diff := cmp.Diff(onEachPort(exportAccepted), verdictsOf(inFlight)); diff != "" {
			t.Errorf("exports in flight when the parent context ended (-want +got):\n%s", diff)
		}
	})
}

type panicStop struct {
	Shutdown    error
	FatalEarly  bool
	Fatal       error
	ServeErrors error
}

func TestAnExecutePanicIsFatalWheneverItHappens(t *testing.T) {
	for _, name := range []string{grpcPortName, httpPortName} {
		t.Run("before the drain ends on "+name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				served, acceptor := servePanicking(t, name)
				draining := served.shutdownWithin(StopGrace)
				close(acceptor.release)
				got := panicStop{
					Shutdown:    draining.result(),
					Fatal:       served.WatchFatal(),
					ServeErrors: errors.Join(served.grpcServe.result(), served.httpServe.result()),
				}
				want := panicStop{
					Fatal: ErrExecutePanicked,
				}
				if diff := cmp.Diff(want, got, cmpopts.EquateErrors()); diff != "" {
					t.Errorf("a panic inside the drain (-want +got):\n%s", diff)
				}
			})
		})
		t.Run("after the forced close on "+name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				served, acceptor := servePanicking(t, name)
				got := panicStop{
					Shutdown: served.shutdownWithin(drainPatience).result(),
				}
				closing := start(served.Close)
				watching := start(served.WatchFatal)
				got.FatalEarly = watching.ended()
				close(acceptor.release)
				got.Fatal = watching.result()
				got.ServeErrors = closing.result()
				want := panicStop{
					Shutdown: context.DeadlineExceeded,
					Fatal:    ErrExecutePanicked,
				}
				if diff := cmp.Diff(want, got, cmpopts.EquateErrors()); diff != "" {
					t.Errorf("a panic after the forced close (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func servePanicking(t *testing.T, name string) (servedIngest, *parkingAcceptor) {
	t.Helper()
	acceptor := newParkingAcceptor()
	served := serveIngest(t, portFor(MaxMaxConnections, func(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error) {
		if _, err := acceptor.accept(ctx, command); err != nil {
			return ingest.AcceptResult{}, err
		}
		panic(panicSecret)
	}))
	acceptor.park(t, served.port(name).dial(t), bearerOf(otlptest.Token))
	return served, acceptor
}

func TestWatchFatalPrefersTheFatalWhenBothAreClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		served := serveIngest(t, portFor(1, acceptingAll))
		served.events.executePanicked()
		if err := served.Shutdown(t.Context()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		for range watchRounds {
			if err := served.WatchFatal(); !errors.Is(err, ErrExecutePanicked) {
				t.Fatalf("WatchFatal = %v, want %v", err, ErrExecutePanicked)
			}
		}
	})
}

func TestAnIngestWithoutOneOfItsGuardsIsRefused(t *testing.T) {
	tests := []struct {
		name string
		args Guards
		want error
	}{
		{
			name: "no tap",
			want: errNoTap,
		},
		{
			name: "no admission",
			args: Guards{
				Tap: NewTap(otlptest.Admitting(), benchOptions()),
			},
			want: errNoAdmission,
		},
		{
			name: "no grpc listener",
			args: Guards{
				Tap:       NewTap(otlptest.Admitting(), benchOptions()),
				Admission: otlptest.Gate(t, AdmissionLimits(unlimitedRate)),
			},
			want: errNoGRPCListener,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			received, err := NewIngest(t.Context(), nil, tt.args, benchOptions())
			if received != nil || !errors.Is(err, tt.want) {
				t.Errorf("NewIngest = %v, %v; want none and %v", received, err, tt.want)
			}
		})
	}
}

func TestNewIngestRefusesOneListenerForBothPorts(t *testing.T) {
	listenerOf := func() *connlimit.Listener {
		return otlptest.Limited(t, otlptest.ListenInMemory(1), ConnectionLimits(1), wallclock.System{})
	}
	shared := listenerOf()
	tests := []struct {
		name string
		http *connlimit.Listener
		want error
	}{
		{
			name: "one listener for both ports",
			http: shared,
			want: errOneListenerForBothPorts,
		},
		{
			name: "a listener for each port",
			http: listenerOf(),
		},
		{
			name: "no http port",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewIngest(t.Context(), nil, Guards{
				Tap:       NewTap(otlptest.Admitting(), benchOptions()),
				Admission: otlptest.Gate(t, AdmissionLimits(unlimitedRate)),
				GRPC:      shared,
				HTTP:      tt.http,
			}, benchOptions())
			if !errors.Is(err, tt.want) {
				t.Errorf("NewIngest = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestAnIngestWithoutAnHTTPListenerServesOnlyGRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := otlptest.ListenInMemory(listenerBufferBytes)
		received := builtIngest(t.Context(), t, otlptest.AcceptorFunc(acceptingAll), Guards{
			Tap:       NewTap(otlptest.Admitting(), benchOptions()),
			Admission: otlptest.Gate(t, AdmissionLimits(unlimitedRate)),
			GRPC:      otlptest.Limited(t, inner, ConnectionLimits(1), wallclock.System{}),
		}, benchOptions())
		if err := received.ServeHTTP(); !errors.Is(err, ErrNoHTTPListener) {
			t.Errorf("ServeHTTP = %v, want %v", err, ErrNoHTTPListener)
		}
		serving := start(received.ServeGRPC)
		mustAccept(t, dialGRPC(t, inner, nil), bearerOf(otlptest.Token))
		if err := errors.Join(received.Shutdown(t.Context()), received.Close(), serving.result()); err != nil {
			t.Errorf("stop = %v, want nil", err)
		}
	})
}

type listenerAt struct {
	net.Listener
	addr   net.Addr
	closed atomic.Bool
}

func (l *listenerAt) Addr() net.Addr {
	return l.addr
}

func (l *listenerAt) Close() error {
	l.closed.Store(true)
	return l.Listener.Close()
}

func exposedListener() *listenerAt {
	return &listenerAt{
		Listener: otlptest.ListenInMemory(1),
		addr: &net.TCPAddr{
			IP:   net.ParseIP(exposedHost),
			Port: 4317,
		},
	}
}

func TestServeChoosesTLSByCertificate(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(map[bool]string{
			false: "plaintext on loopback",
			true:  "tls with a certificate",
		}[secure], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				setup := portFor(1, acceptingAll)
				setup.secure = secure
				served := serveIngest(t, setup)
				if diff := cmp.Diff(onEachPort(exportAccepted), served.newcomers(t, bearerOf(otlptest.Token))); diff != "" {
					t.Errorf("exports with tls %t (-want +got):\n%s", secure, diff)
				}
			})
		})
	}
}

func TestServeRefusesPlaintextOffLoopback(t *testing.T) {
	tests := []struct {
		name  string
		serve func(received *Ingest) error
		field string
	}{
		{
			name:  grpcPortName,
			serve: (*Ingest).ServeGRPC,
			field: string(FieldAddress),
		},
		{
			name:  httpPortName,
			serve: (*Ingest).ServeHTTP,
			field: string(FieldHTTPAddress),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner := map[string]*listenerAt{
					grpcPortName: exposedListener(),
					httpPortName: exposedListener(),
				}
				received := builtIngest(t.Context(), t, otlptest.AcceptorFunc(acceptingAll), Guards{
					Tap:       NewTap(otlptest.Admitting(), benchOptions()),
					Admission: otlptest.Gate(t, AdmissionLimits(unlimitedRate)),
					GRPC:      otlptest.Limited(t, inner[grpcPortName], ConnectionLimits(1), wallclock.System{}),
					HTTP:      otlptest.Limited(t, inner[httpPortName], ConnectionLimits(1), wallclock.System{}),
				}, benchOptions())
				t.Cleanup(func() {
					if err := received.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				})
				serving := start(func() error {
					return tt.serve(received)
				})
				if !serving.ended() {
					t.Fatal("a plaintext port open to every interface is served")
				}
				err := serving.result()
				if !errors.Is(err, netaddr.ErrNotLoopback) || !strings.Contains(err.Error(), tt.field) {
					t.Errorf("serve = %v, want %v about %s", err, netaddr.ErrNotLoopback, tt.field)
				}
				if !inner[tt.name].closed.Load() {
					t.Error("the refused listener stays open")
				}
			})
		})
	}
}

const crowdedConnections = 2

func overfilled(unreleased int) connlimit.Stats {
	return connlimit.Stats{
		Open:             crowdedConnections,
		Accepted:         2 * crowdedConnections,
		EvictedOverShare: crowdedConnections,
		Unreleased:       unreleased,
	}
}

type stopFunc func(served servedIngest) *running

func stopCases() map[string]stopFunc {
	return map[string]stopFunc{
		"without a stop": func(servedIngest) *running {
			return start(func() error {
				return nil
			})
		},
		"during Shutdown": func(served servedIngest) *running {
			return served.shutdownWithin(StopGrace)
		},
		"during Close": func(served servedIngest) *running {
			return start(served.Close)
		},
	}
}

func TestUnreleasedReturnsToZeroThroughTheServer(t *testing.T) {
	unreleasedBeside := map[string]int{
		grpcPortName: 0,
		httpPortName: crowdedConnections,
	}
	for name, unreleased := range unreleasedBeside {
		for ending, stop := range stopCases() {
			for _, panics := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s %s, panics %t", name, ending, panics), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						acceptor := newParkingAcceptor()
						served := serveIngest(t, portFor(crowdedConnections, func(ctx context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error) {
							result, err := acceptor.accept(ctx, command)
							if panics {
								panic(panicSecret)
							}
							return result, err
						}))
						port := served.port(name)
						for range 2 * crowdedConnections {
							acceptor.park(t, port.dial(t), bearerOf(otlptest.Token))
						}
						if diff := cmp.Diff(overfilled(unreleased), port.settled()); diff != "" {
							t.Errorf("a port whose evicted exports still run (-want +got):\n%s", diff)
						}
						stopping := stop(served)
						synctest.Wait()
						close(acceptor.release)
						if err := stopping.result(); err != nil {
							t.Errorf("stop: %v", err)
						}
						if got := port.settled().Unreleased; got != 0 {
							t.Errorf("%d connections unreleased once the exports ended, want none", got)
						}
					})
				})
			}
		}
	}
}

func TestAnEvictedHTTPRequestReleasesItsConnection(t *testing.T) {
	refusedTail := func(t *testing.T, client httpClient) {
		t.Helper()
		stream := exportOf(t).encoded()
		client.sendBytes(stream[:len(stream)-unsentTailBytes])
	}
	unreadAnswer := func(t *testing.T, client httpClient) {
		t.Helper()
		client.send(exportOf(t))
	}
	tests := []struct {
		name      string
		admission admission.Limits
		occupy    func(t *testing.T, client httpClient)
	}{
		{
			name:      "draining a 429",
			admission: AdmissionLimits(rateLimitedPerSecond),
			occupy:    refusedTail,
		},
		{
			name:      "writing to a client that does not read",
			admission: AdmissionLimits(unlimitedRate),
			occupy:    unreadAnswer,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				setup := portFor(crowdedConnections, acceptingAll)
				setup.admission = tt.admission
				served := serveIngest(t, setup)
				for range 2 * crowdedConnections {
					tt.occupy(t, served.dialHTTP(t))
					synctest.Wait()
				}
				if diff := cmp.Diff(overfilled(0), served.httpPort.settled()); diff != "" {
					t.Errorf("a port after two evictions (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestIngestStatsCountWhatTheHTTPPortRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		served := serveIngest(t, portFor(MaxMaxConnections, acceptingAll))
		lost := bodyless("GET", "/nowhere", bearerOf(otlptest.Token))
		served.dialHTTP(t).ask(lost)
		served.dialHTTP(t).ask(lost)
		synctest.Wait()
		want := IngestStats{
			Refused: map[string]uint64{
				"path_not_found":         2,
				"method_not_allowed":     0,
				"unsupported_media_type": 0,
				"unsupported_encoding":   0,
				"body_too_large":         0,
				"bad_gzip":               0,
			},
		}
		if diff := cmp.Diff(want, served.Stats()); diff != "" {
			t.Errorf("stats after two requests to an unknown path (-want +got):\n%s", diff)
		}
	})
}

func TestAMalformedBodyIsUndecodableAndABadGzipIsNot(t *testing.T) {
	tests := []struct {
		name    string
		args    func(request *rawRequest)
		want    uint64
		badGzip uint64
	}{
		{
			name: "a malformed body",
			args: func(request *rawRequest) {
				request.body = otlptest.Message(resourceSpansField, []byte{truncatedTag})
			},
			want: 1,
		},
		{
			name: "a body that is not gzip",
			args: func(request *rawRequest) {
				request.headers = append(request.headers, "Content-Encoding: gzip")
			},
			badGzip: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				served := serveIngest(t, portFor(MaxMaxConnections, acceptingAll))
				request := exportOf(t)
				tt.args(&request)
				served.dialHTTP(t).ask(request)
				synctest.Wait()
				stats := served.Stats()
				if diff := cmp.Diff([]uint64{tt.want, tt.badGzip}, []uint64{stats.Undecodable, stats.Refused["bad_gzip"]}); diff != "" {
					t.Errorf("undecodable and bad gzip (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestIngestStatsCountWhatTheHTTPPortCouldNotServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		served := serveIngest(t, portFor(MaxMaxConnections, acceptingAll))
		client := served.dialHTTP(t)
		client.sendBytes(append(asStillStreaming(exportOf(t)).encoded(), brokenChunk...))
		if diff := cmp.Diff([]int{http.StatusBadRequest}, client.statuses(1)); diff != "" {
			t.Errorf("a body with a broken chunk (-want +got):\n%s", diff)
		}
		for range serverErrorLines {
			served.httpServer.ErrorLog.Print(acceptFailure)
		}
		want := IngestStats{
			ServerErrors: serverErrorLines,
			Interrupted:  1,
		}
		if diff := cmp.Diff(want, served.Stats(), cmpopts.IgnoreFields(IngestStats{}, "Refused")); diff != "" {
			t.Errorf("stats after a broken body and repeated server errors (-want +got):\n%s", diff)
		}
	})
}
