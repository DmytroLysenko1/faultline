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
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/peer"
)

const (
	netHTTPHeaderSlackBytes = 4 << 10
	readBudgetBytes         = MaxHeaderListBytes + netHTTPHeaderSlackBytes - 1
	receivedBudgetBytes     = 20<<10 - 1
	handshakeBudgetBytes    = 8 << 10
	liftedBudgetBytes       = math.MaxInt64
	maxHeaderValues         = 500
	readOperation           = "read"
)

var errReadBudgetSpent = errors.New("read budget of the connection is spent")

type connKey struct{}

type readBudget struct {
	size int64
	left atomic.Int64
	cut  atomic.Bool
}

func (b *readBudget) read(from net.Conn, p []byte) (int, error) {
	left := b.left.Load()
	if left <= 0 {
		return 0, errReadBudgetSpent
	}
	n, err := readUnwrapped(from, p[:min(int64(len(p)), left)])
	b.left.Add(-int64(n))
	return n, err
}

func (b *readBudget) lift() {
	b.limitTo(liftedBudgetBytes)
}

func (b *readBudget) arm() {
	b.limitTo(b.size)
}

func (b *readBudget) limitTo(bytes int64) {
	b.left.Store(bytes)
}

type budgetConn struct {
	net.Conn
	budget readBudget
}

func newBudgetConn(conn net.Conn, size int64) *budgetConn {
	budgeted := &budgetConn{
		Conn: conn,
		budget: readBudget{
			size: size,
		},
	}
	budgeted.budget.arm()
	return budgeted
}

func readUnwrapped(conn net.Conn, p []byte) (int, error) {
	return conn.Read(p) //nolint:wrapcheck // net/http compares the read error with io.EOF, a wrapped one breaks it
}

func (b *budgetConn) Read(p []byte) (int, error) {
	n, err := b.budget.read(b.Conn, p)
	if errors.Is(err, errReadBudgetSpent) {
		return n, b.closedWithoutAnswer()
	}
	return n, err
}

func (b *budgetConn) closedWithoutAnswer() error {
	return &net.OpError{
		Op:     readOperation,
		Net:    b.LocalAddr().Network(),
		Source: b.LocalAddr(),
		Addr:   b.RemoteAddr(),
		Err:    errReadBudgetSpent,
	}
}

type securedConn struct {
	*tls.Conn
	received *budgetConn
	budget   readBudget
	reading  sync.Mutex
}

func newSecuredConn(conn net.Conn, config *tls.Config) *securedConn {
	received := newBudgetConn(conn, receivedBudgetBytes)
	secured := &securedConn{
		Conn:     tls.Server(received, config),
		received: received,
		budget: readBudget{
			size: readBudgetBytes,
		},
	}
	secured.budget.arm()
	secured.received.budget.limitTo(handshakeBudgetBytes)
	return secured
}

func (s *securedConn) Read(p []byte) (int, error) {
	s.reading.Lock()
	defer s.reading.Unlock()
	n, err := s.budget.read(s.Conn, p)
	if n > 0 {
		s.received.budget.arm()
	}
	return n, err
}

func (s *securedConn) Close() error {
	if !s.reading.TryLock() {
		return s.closeUnderTheRead()
	}
	defer s.reading.Unlock()
	if err := s.Conn.Close(); err != nil {
		return fmt.Errorf("close the secured connection: %w", err)
	}
	return nil
}

func (s *securedConn) closeUnderTheRead() error {
	if err := s.received.Close(); err != nil {
		return fmt.Errorf("close the connection under its read: %w", err)
	}
	return nil
}

func (s *securedConn) HandshakeContext(ctx context.Context) error {
	if err := s.Conn.HandshakeContext(ctx); err != nil {
		return withLentConn(err)
	}
	s.received.budget.arm()
	return nil
}

type lentConn struct {
	net.Conn
}

func (lentConn) Close() error {
	return nil
}

func withLentConn(handshake error) error {
	plaintext, found := errors.AsType[tls.RecordHeaderError](handshake)
	if !found || plaintext.Conn == nil {
		return handshake
	}
	plaintext.Conn = lentConn{
		Conn: plaintext.Conn,
	}
	return plaintext
}

type budgetListener struct {
	net.Listener
	security *tls.Config
}

func (l budgetListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err //nolint:wrapcheck // http.Server retries an accept error only when it asserts to net.Error
	}
	if l.security != nil {
		return newSecuredConn(conn, l.security), nil
	}
	return newBudgetConn(conn, readBudgetBytes), nil
}

func connContext(ctx context.Context, conn net.Conn) context.Context {
	withConn := context.WithValue(ctx, connKey{}, conn)
	return peer.NewContext(withConn, &peer.Peer{
		Addr: conn.RemoteAddr(),
	})
}

func budgetOf(ctx context.Context) (*readBudget, bool) {
	switch conn := ctx.Value(connKey{}).(type) {
	case *budgetConn:
		return &conn.budget, true
	case *securedConn:
		return &conn.budget, true
	}
	return nil, false
}

func readingCut(ctx context.Context) bool {
	budget, found := budgetOf(ctx)
	return found && budget.cut.Load()
}

type trackedBody struct {
	io.ReadCloser
	request *http.Request
	atEOF   bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) {
		b.atEOF = true
		b.request.Trailer = nil
	}
	return n, err
}

type exchangeFunc func(ctx context.Context, x httpExchange)

type connectionGuard struct {
	next   exchangeFunc
	events *events
}

func guardConnection(next exchangeFunc, shared *events) http.Handler {
	return connectionGuard{
		next:   next,
		events: shared,
	}
}

func (g connectionGuard) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	ctx := withTraceparentOf(request.Context(), request.Header)
	if budget, found := budgetOf(ctx); found {
		budget.lift()
		defer budget.arm()
	}
	exchange := newHTTPExchange(ctx, writer, request, g.events)
	controller := http.NewResponseController(writer)
	defer exchange.exit(ctx, controller)
	exchange.resumeReading(ctx, controller)
	g.next(ctx, exchange)
}

func (x httpExchange) exit(ctx context.Context, controller *http.ResponseController) {
	recovered := recover()
	if recovered == nil {
		x.answered(ctx, controller)
		return
	}
	x.countPanic(ctx, recovered)
	x.abortConnection(ctx, controller)
}

func (x httpExchange) answered(ctx context.Context, controller *http.ResponseController) {
	if x.closesAfterAnswer(ctx) {
		x.abortConnection(ctx, controller)
	}
}

func (x httpExchange) closesAfterAnswer(ctx context.Context) bool {
	return !x.body.atEOF || readingCut(ctx)
}

func (x httpExchange) abortConnection(ctx context.Context, controller *http.ResponseController) {
	x.stopReading(ctx, controller)
	panic(http.ErrAbortHandler)
}

func newHTTPServer(
	ctx context.Context,
	handler *httpHandler,
	certificate *tls.Certificate,
	options Options,
) *http.Server {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	return &http.Server{
		Handler:                      guardConnection(handler.serve, handler.export.events),
		TLSConfig:                    httpTransportSecurity(certificate),
		Protocols:                    protocols,
		ReadHeaderTimeout:            ConnectionTimeout,
		ReadTimeout:                  options.SlotHoldLimit,
		WriteTimeout:                 options.SlotHoldLimit,
		IdleTimeout:                  options.Keepalive.MaxConnectionIdle,
		MaxHeaderBytes:               MaxHeaderListBytes,
		MaxHeaderValueCount:          maxHeaderValues,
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
		security: server.TLSConfig,
	}
	return fmt.Errorf("serve otlp http: %w", server.Serve(budgeted))
}
