package natsjstest

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	natsScheme      = "nats://"
	RefusedURL      = natsScheme + porttest.Refused
	RefusedOtherURL = natsScheme + porttest.RefusedOther
	resetLinger     = 0
	unresolvedURL   = natsScheme + "faultline-missing.invalid:4222"
)

var errNoNameServer = errors.New("this test has no name server")

type answer func(conn net.Conn) bool

type Endpoint struct {
	URL      string
	accepted atomic.Int64
}

func (e *Endpoint) Accepted() int64 {
	return e.accepted.Load()
}

func SilentEndpoint(tb testing.TB) *Endpoint {
	tb.Helper()
	return answer(holdOpen).serve(tb)
}

func ClosingEndpoint(tb testing.TB) *Endpoint {
	tb.Helper()
	return answer(closeAtOnce).serve(tb)
}

func UnresolvedURL(tb testing.TB) string {
	tb.Helper()
	machine := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial:     dialNoNameServer,
	}
	tb.Cleanup(func() {
		net.DefaultResolver = machine
	})
	return unresolvedURL
}

func dialNoNameServer(context.Context, string, string) (net.Conn, error) {
	return nil, errNoNameServer
}

func ResettingEndpoint(tb testing.TB) *Endpoint {
	tb.Helper()
	return answer(resetAtOnce).serve(tb)
}

func FlappingEndpoint(tb testing.TB) *Endpoint {
	tb.Helper()
	var answered atomic.Int64
	alternate := func(conn net.Conn) bool {
		if answered.Add(1)%2 == 1 {
			return closeAtOnce(conn)
		}
		return resetAtOnce(conn)
	}
	return answer(alternate).serve(tb)
}

func (a answer) serve(tb testing.TB) *Endpoint {
	tb.Helper()
	listener := porttest.Listen(tb)
	endpoint := &Endpoint{
		URL: natsScheme + listener.Addr().String(),
	}
	var served sync.WaitGroup
	served.Go(func() {
		endpoint.accept(tb, listener, a)
	})
	tb.Cleanup(func() {
		if err := listener.Close(); err != nil {
			tb.Errorf("close the endpoint: %v", err)
		}
		served.Wait()
	})
	return endpoint
}

func (e *Endpoint) accept(tb testing.TB, listener net.Listener, reply answer) {
	var held []net.Conn
	defer closeHeld(tb, &held)
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		e.accepted.Add(1)
		if reply(conn) {
			held = append(held, conn)
		}
	}
}

func closeHeld(tb testing.TB, held *[]net.Conn) {
	for _, conn := range *held {
		CloseQuietly(tb, conn)
	}
}

func holdOpen(net.Conn) bool {
	return true
}

func closeAtOnce(conn net.Conn) bool {
	return conn.Close() != nil
}

func resetAtOnce(conn net.Conn) bool {
	tcp, isTCP := conn.(*net.TCPConn)
	if isTCP {
		if err := tcp.SetLinger(resetLinger); err != nil {
			return true
		}
	}
	return conn.Close() != nil
}

func CloseQuietly(tb testing.TB, conn net.Conn) {
	tb.Helper()
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		tb.Errorf("close a held connection: %v", err)
	}
}

func StartWithoutJetStream(tb testing.TB, configure ...func(*server.Options)) string {
	tb.Helper()
	running, err := server.NewServer(configured(&server.Options{
		Host:       porttest.LoopbackHost,
		Port:       anyPort,
		MaxPayload: MaxPayload,
		NoSigs:     true,
		NoLog:      true,
	}, configure))
	if err != nil {
		tb.Fatalf("nats server without JetStream: %v", err)
	}
	go running.Start()
	tb.Cleanup(func() {
		running.Shutdown()
		running.WaitForShutdown()
	})
	if !running.ReadyForConnections(readyTimeout) {
		tb.Fatalf("nats server without JetStream not ready after %s", readyTimeout)
	}
	return running.ClientURL()
}
