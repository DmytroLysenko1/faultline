package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"sync/atomic"

	"google.golang.org/grpc/peer"
)

const (
	netHTTPHeaderSlackBytes = 4 << 10
	headerBudgetBytes       = MaxHeaderListBytes + netHTTPHeaderSlackBytes - 1
	liftedBudgetBytes       = math.MaxInt64
	readOperation           = "read"
)

var errHeaderBudgetSpent = errors.New("request header budget of the connection is spent")

type connKey struct{}

type budgetConn struct {
	net.Conn
	left atomic.Int64
}

func newBudgetConn(conn net.Conn) *budgetConn {
	budget := &budgetConn{
		Conn: conn,
	}
	budget.arm()
	return budget
}

func (b *budgetConn) Read(p []byte) (int, error) {
	left := b.left.Load()
	if left <= 0 {
		return 0, &net.OpError{
			Op:     readOperation,
			Net:    b.LocalAddr().Network(),
			Source: b.LocalAddr(),
			Addr:   b.RemoteAddr(),
			Err:    errHeaderBudgetSpent,
		}
	}
	n, err := b.Conn.Read(p[:min(int64(len(p)), left)])
	b.left.Add(-int64(n))
	return n, err //nolint:wrapcheck // net/http compares the read error with io.EOF and net.Error, a wrapped error breaks both
}

func (b *budgetConn) lift() {
	b.left.Store(liftedBudgetBytes)
}

func (b *budgetConn) arm() {
	b.left.Store(headerBudgetBytes)
}

type budgetListener struct {
	net.Listener
}

func (l budgetListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err //nolint:wrapcheck // http.Server retries an accept error only when it asserts to net.Error
	}
	return newBudgetConn(conn), nil
}

func connContext(ctx context.Context, conn net.Conn) context.Context {
	withConn := context.WithValue(ctx, connKey{}, conn)
	return peer.NewContext(withConn, &peer.Peer{
		Addr: conn.RemoteAddr(),
	})
}

func budgetOf(ctx context.Context) (*budgetConn, bool) {
	conn, stored := ctx.Value(connKey{}).(net.Conn)
	if !stored {
		return nil, false
	}
	if secured, isTLS := conn.(*tls.Conn); isTLS {
		conn = secured.NetConn()
	}
	budget, found := conn.(*budgetConn)
	return budget, found
}

type connectionGuard struct {
	next http.Handler
}

func guardConnection(next http.Handler) http.Handler {
	return connectionGuard{
		next: next,
	}
}

func (g connectionGuard) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if budget, found := budgetOf(request.Context()); found {
		budget.lift()
		defer budget.arm()
	}
	g.next.ServeHTTP(writer, request)
}

func newHTTPServer(ctx context.Context, handler *httpHandler, certificate *tls.Certificate, options Options) *http.Server {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	return &http.Server{
		Handler:                      guardConnection(handler),
		TLSConfig:                    httpTransportSecurity(certificate),
		Protocols:                    protocols,
		ReadHeaderTimeout:            ConnectionTimeout,
		ReadTimeout:                  options.SlotHoldLimit + ConnectionTimeout,
		IdleTimeout:                  MaxConnectionIdle,
		MaxHeaderBytes:               MaxHeaderListBytes,
		DisableGeneralOptionsHandler: true,
		ConnContext:                  connContext,
		ErrorLog:                     log.New(handler.export.events, "", 0),
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}
}

func httpTransportSecurity(certificate *tls.Certificate) *tls.Config {
	if certificate == nil {
		return nil
	}
	return httpTLS(certificate)
}

func serveHTTP(server *http.Server, listener net.Listener) error {
	budgeted := budgetListener{
		Listener: listener,
	}
	if server.TLSConfig != nil {
		return fmt.Errorf("serve otlp http over tls: %w", server.ServeTLS(budgeted, "", ""))
	}
	return fmt.Errorf("serve otlp http: %w", server.Serve(budgeted))
}
