package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"sync/atomic"

	"google.golang.org/grpc/peer"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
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
	cut  atomic.Bool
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

func readingCut(ctx context.Context) bool {
	budget, found := budgetOf(ctx)
	return found && budget.cut.Load()
}

type trackedBody struct {
	io.ReadCloser
	atEOF bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) {
		b.atEOF = true
	}
	return n, err
}

type connectionGuard struct {
	next        http.Handler
	events      *events
	connections *connlimit.Listener
}

func guardConnection(next http.Handler, shared *events, connections *connlimit.Listener) http.Handler {
	return connectionGuard{
		next:        next,
		events:      shared,
		connections: connections,
	}
}

func (g connectionGuard) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	ctx := withTraceparentOf(request.Context(), request.Header)
	visit := g.connections.Serving(remoteOf(ctx))
	defer visit.Served()
	if budget, found := budgetOf(ctx); found {
		budget.lift()
		defer budget.arm()
	}
	exchange := httpExchange{
		writer:  writer,
		request: request,
		events:  g.events,
	}
	controller := http.NewResponseController(writer)
	body := &trackedBody{
		ReadCloser: request.Body,
		atEOF:      request.Body == http.NoBody,
	}
	defer exchange.exit(ctx, controller, body)
	exchange.enableFullDuplex(ctx, controller)
	tracked := request.WithContext(ctx)
	tracked.Body = body
	g.next.ServeHTTP(writer, tracked)
}

func (x httpExchange) enableFullDuplex(ctx context.Context, controller *http.ResponseController) {
	if err := controller.EnableFullDuplex(); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("enable full duplex: %w", err))
		panic(http.ErrAbortHandler)
	}
}

func (x httpExchange) exit(ctx context.Context, controller *http.ResponseController, body *trackedBody) {
	recovered := recover()
	if recovered == nil {
		x.answered(ctx, controller, body)
		return
	}
	x.countPanic(ctx, recovered)
	x.abortConnection(ctx, controller)
}

func (x httpExchange) answered(ctx context.Context, controller *http.ResponseController, body *trackedBody) {
	if body.atEOF && !readingCut(ctx) {
		return
	}
	if err := controller.Flush(); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("flush before closing: %w", err))
	}
	x.abortConnection(ctx, controller)
}

func (x httpExchange) abortConnection(ctx context.Context, controller *http.ResponseController) {
	x.stopReading(ctx, controller)
	panic(http.ErrAbortHandler)
}

func newHTTPServer(
	ctx context.Context,
	handler *httpHandler,
	connections *connlimit.Listener,
	certificate *tls.Certificate,
	options Options,
) *http.Server {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	return &http.Server{
		Handler:                      guardConnection(handler, handler.export.events, connections),
		TLSConfig:                    httpTransportSecurity(certificate),
		Protocols:                    protocols,
		ReadHeaderTimeout:            ConnectionTimeout,
		ReadTimeout:                  options.SlotHoldLimit + ConnectionTimeout,
		WriteTimeout:                 options.SlotHoldLimit,
		IdleTimeout:                  options.Keepalive.MaxConnectionIdle,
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
