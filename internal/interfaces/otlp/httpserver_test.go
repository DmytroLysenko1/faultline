package otlp

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
)

const (
	pipeNetwork         = "pipe"
	unreadBodyBytes     = 100 << 10
	sentBodyBytes       = 100
	chunkedTransfer     = "Transfer-Encoding: chunked"
	httpRequestLine     = "%s %s HTTP/1.1\r\nHost: otlp\r\n"
	headerLineEnd       = "\r\n"
	contentLengthLine   = "Content-Length: %d\r\n"
	stopNever           = -1
	loopbackConnections = 64
	serverFailedEvent   = "otlp.http.server.failed"
	garbageHandshakes   = 500
	garbageHandshake    = "not a TLS client hello\r\n\r\n"
	acceptFailurePrefix = "http: Accept error"
	acceptFailure       = acceptFailurePrefix + ": accept tcp: too many open files; retrying in 5ms"
)

type pipeAddr struct{}

func (pipeAddr) Network() string {
	return pipeNetwork
}

func (pipeAddr) String() string {
	return pipeNetwork
}

type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *pipeListener) Addr() net.Addr {
	return pipeAddr{}
}

func (l *pipeListener) dial(t *testing.T) *rawClient {
	t.Helper()
	return l.dialWith(t, nil)
}

func (l *pipeListener) dialWith(t *testing.T, secure *tls.Config) *rawClient {
	t.Helper()
	client, server := net.Pipe()
	l.conns <- server
	if secure == nil {
		return newRawClient(t, client)
	}
	secured := tls.Client(client, secure)
	if err := secured.HandshakeContext(t.Context()); err != nil {
		t.Fatalf("handshake over the pipe: %v", err)
	}
	return newRawClient(t, secured)
}

type serverFixture struct {
	runFixture
	handler *httpHandler
	server  *http.Server
}

func serverOf(t *testing.T, fixture runFixture) serverFixture {
	t.Helper()
	return serverWith(t, fixture, nil)
}

func serverWith(t *testing.T, fixture runFixture, certificate *tls.Certificate) serverFixture {
	t.Helper()
	handler := handlerOf(fixture)
	options := DefaultOptions(logtest.Logger(fixture.logs), fixture.clock)
	server := newHTTPServer(t.Context(), handler, certificate, options)
	return serverFixture{
		runFixture: fixture,
		handler:    handler,
		server:     server,
	}
}

func (f serverFixture) serve(t *testing.T, listener net.Listener) {
	t.Helper()
	served := make(chan error, 1)
	go func() {
		served <- serveHTTP(f.server, listener)
	}()
	t.Cleanup(func() {
		if err := f.server.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve ended with %v, want http.ErrServerClosed", err)
		}
	})
}

func (f serverFixture) servePipes(t *testing.T) *pipeListener {
	t.Helper()
	listener := newPipeListener()
	f.serve(t, listener)
	return listener
}

func (f serverFixture) handlersInFlight() int {
	f.handler.inFlight.mu.Lock()
	defer f.handler.inFlight.mu.Unlock()
	return f.handler.inFlight.count
}

type rawClient struct {
	t       *testing.T
	conn    net.Conn
	reader  *bufio.Reader
	writers sync.WaitGroup
}

func newRawClient(t *testing.T, conn net.Conn) *rawClient {
	t.Helper()
	client := &rawClient{
		t:      t,
		conn:   conn,
		reader: bufio.NewReader(conn),
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !closedByThePeer(err) {
			t.Errorf("close the client conn: %v", err)
		}
		client.writers.Wait()
	})
	return client
}

func endedByThePeer(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || closedByThePeer(err)
}

func (c *rawClient) ended(err error) bool {
	if endedByThePeer(err) {
		return true
	}
	c.t.Errorf("the server neither answered nor closed the connection: %v", err)
	return false
}

func closedByThePeer(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)
}

func (c *rawClient) send(requests ...rawRequest) {
	var stream bytes.Buffer
	for _, request := range requests {
		stream.Write(request.encoded())
	}
	c.sendBytes(stream.Bytes())
}

func (c *rawClient) sendBytes(stream []byte) {
	c.writers.Go(func() {
		if _, err := c.conn.Write(stream); err != nil {
			return
		}
	})
}

type answer struct {
	Status     int
	RetryAfter string
}

func (c *rawClient) answers(limit int) []answer {
	read, _ := c.exchange(limit)
	return read
}

func discardBody(response *http.Response) error {
	_, err := io.Copy(io.Discard, response.Body)
	return errors.Join(err, response.Body.Close())
}

func (c *rawClient) exchange(limit int) ([]answer, bool) {
	var read []answer
	for limit == stopNever || len(read) < limit {
		response, err := http.ReadResponse(c.reader, nil)
		if err != nil {
			return read, c.ended(err)
		}
		read = append(read, answer{
			Status:     response.StatusCode,
			RetryAfter: response.Header.Get(retryAfterHeader.String()),
		})
		if err := discardBody(response); err != nil {
			return read, c.ended(err)
		}
	}
	return read, false
}

type rawRequest struct {
	method    string
	target    string
	headers   []string
	body      []byte
	declared  int
	chunked   bool
	streaming bool
}

func (r rawRequest) encoded() []byte {
	var stream bytes.Buffer
	fmt.Fprintf(&stream, httpRequestLine, r.method, r.target)
	for _, header := range r.headers {
		stream.WriteString(header + headerLineEnd)
	}
	if r.chunked {
		stream.WriteString(chunkedTransfer + headerLineEnd + headerLineEnd)
		stream.Write(chunkedBytes(r.body, r.streaming))
		return stream.Bytes()
	}
	fmt.Fprintf(&stream, contentLengthLine, max(r.declared, len(r.body)))
	stream.WriteString(headerLineEnd)
	stream.Write(r.body)
	return stream.Bytes()
}

func chunkedBytes(body []byte, streaming bool) []byte {
	var stream bytes.Buffer
	if len(body) > 0 {
		fmt.Fprintf(&stream, "%x\r\n", len(body))
		stream.Write(body)
		stream.WriteString(headerLineEnd)
	}
	if streaming {
		return stream.Bytes()
	}
	stream.WriteString("0\r\n\r\n")
	return stream.Bytes()
}

func exportHeaders() []string {
	return []string{
		contentTypeHeader.String() + ": " + protobufMediaType.String(),
		"Authorization: " + bearerOf(otlptest.Token),
	}
}

func exportOf(t *testing.T) rawRequest {
	t.Helper()
	return rawRequest{
		method:  http.MethodPost,
		target:  tracesPath.String(),
		headers: exportHeaders(),
		body:    encodedSpans(t),
	}
}

func unreadOf(method, target string) rawRequest {
	return rawRequest{
		method:  method,
		target:  target,
		headers: exportHeaders(),
		body:    make([]byte, unreadBodyBytes),
	}
}

func keepFixture(_ *testing.T, fixture serverFixture) serverFixture {
	return fixture
}

func requestsOf(requests ...rawRequest) func(t *testing.T) []rawRequest {
	return func(*testing.T) []rawRequest {
		return requests
	}
}

func exportsOf(count int, shape func(rawRequest) rawRequest) func(t *testing.T) []rawRequest {
	return func(t *testing.T) []rawRequest {
		requests := make([]rawRequest, 0, count)
		for range count {
			requests = append(requests, shape(exportOf(t)))
		}
		return requests
	}
}

func asIs(request rawRequest) rawRequest {
	return request
}

type slowBodyOutcome struct {
	Answers     []answer
	ClosedAfter time.Duration
	TooSlow     uint64
	InUse       int
}

func TestHTTPSlowBodyFreesTheSlotWith503(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := serverOf(t, newRunFixture(t, acceptFunc(accepting)))
		client := fixture.servePipes(t).dial(t)
		request := exportOf(t)
		request.declared = unreadBodyBytes
		request.body = make([]byte, sentBodyBytes)
		started := time.Now()
		client.send(request)
		answers := client.answers(stopNever)
		stats := fixture.gate.Admission.Stats()
		got := slowBodyOutcome{
			Answers:     answers,
			ClosedAfter: time.Since(started),
			TooSlow:     stats.TooSlow,
			InUse:       stats.InUse,
		}
		want := slowBodyOutcome{
			Answers: []answer{
				{
					Status: http.StatusServiceUnavailable,
				},
			},
			ClosedAfter: SlotHoldLimit,
			TooSlow:     1,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("slow body (-want +got):\n%s", diff)
		}
	})
}

type stalledReaderOutcome struct {
	ClosedAfter time.Duration
	InFlight    int
}

func TestHTTPWriteWatchdogCutsASlowReader(t *testing.T) {
	tests := []struct {
		name     string
		requests func(t *testing.T) []rawRequest
	}{
		{
			name:     "one refused request",
			requests: requestsOf(unreadOf(http.MethodPost, "/v1/logs")),
		},
		{
			name:     "two pipelined exports",
			requests: exportsOf(2, asIs),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := serverOf(t, newRunFixture(t, acceptFunc(accepting)))
				closed := make(chan struct{})
				fixture.server.ConnState = func(_ net.Conn, state http.ConnState) {
					if state == http.StateClosed {
						close(closed)
					}
				}
				client := fixture.servePipes(t).dial(t)
				started := time.Now()
				client.send(test.requests(t)...)
				<-closed
				closedAfter := time.Since(started)
				synctest.Wait()
				got := stalledReaderOutcome{
					ClosedAfter: closedAfter,
					InFlight:    fixture.handlersInFlight(),
				}
				want := stalledReaderOutcome{
					ClosedAfter: ConnectionTimeout,
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("stalled reader (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type serverSettings struct {
	MaxHeaderBytes               int
	ReadHeaderTimeout            time.Duration
	ReadTimeout                  time.Duration
	WriteTimeout                 time.Duration
	IdleTimeout                  time.Duration
	DisableGeneralOptionsHandler bool
	HTTP1                        bool
	HTTP2                        bool
	UnencryptedHTTP2             bool
}

func TestHTTPServerSettings(t *testing.T) {
	fixture := serverOf(t, newRunFixture(t, acceptFunc(accepting)))
	server := fixture.server
	got := serverSettings{
		MaxHeaderBytes:               server.MaxHeaderBytes,
		ReadHeaderTimeout:            server.ReadHeaderTimeout,
		ReadTimeout:                  server.ReadTimeout,
		WriteTimeout:                 server.WriteTimeout,
		IdleTimeout:                  server.IdleTimeout,
		DisableGeneralOptionsHandler: server.DisableGeneralOptionsHandler,
		HTTP1:                        server.Protocols.HTTP1(),
		HTTP2:                        server.Protocols.HTTP2(),
		UnencryptedHTTP2:             server.Protocols.UnencryptedHTTP2(),
	}
	want := serverSettings{
		MaxHeaderBytes:               16384,
		ReadHeaderTimeout:            3 * time.Second,
		ReadTimeout:                  18 * time.Second,
		IdleTimeout:                  time.Minute,
		DisableGeneralOptionsHandler: true,
		HTTP1:                        true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("server settings (-want +got):\n%s", diff)
	}
}

type serverErrorLines struct {
	Events     []any
	Handshakes int
	Accepts    int
}

func serverErrorLinesOf(t *testing.T, logs *logtest.Buffer) serverErrorLines {
	t.Helper()
	lines := logtest.ErrorLines(t, logs)
	got := serverErrorLines{
		Events: logtest.Values(lines, slog.MessageKey),
	}
	for _, failure := range logtest.Values(lines, "error") {
		text, isText := failure.(string)
		if isText && strings.HasPrefix(text, handshakeFailurePrefix) {
			got.Handshakes++
		}
		if isText && strings.HasPrefix(text, acceptFailurePrefix) {
			got.Accepts++
		}
	}
	return got
}

func sendGarbageHandshake(t *testing.T, address string) {
	t.Helper()
	conn, err := dialLoopback(t, address, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", address, err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the garbage handshake: %v", err)
		}
	}()
	if _, err := conn.Write([]byte(garbageHandshake)); err != nil {
		t.Fatalf("send a garbage handshake: %v", err)
	}
	if _, err := io.Copy(io.Discard, conn); err != nil && !closedByThePeer(err) {
		t.Fatalf("read until the server closes: %v", err)
	}
}

func TestHTTPServerErrorsAreThrottledButAcceptErrorsStayVisible(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), secureLoopback())
	for range garbageHandshakes {
		sendGarbageHandshake(t, server.address)
	}
	server.server.ErrorLog.Print(acceptFailure)
	want := serverErrorLines{
		Events:     []any{serverFailedEvent, serverFailedEvent},
		Handshakes: 1,
		Accepts:    1,
	}
	if diff := cmp.Diff(want, serverErrorLinesOf(t, server.logs)); diff != "" {
		t.Errorf("server error lines after %d garbage handshakes (-want +got):\n%s", garbageHandshakes, diff)
	}
}

type loopbackServer struct {
	serverFixture
	address  string
	limited  *connlimit.Listener
	secure   *tls.Config
	accepted <-chan struct{}
}

type loopbackSetup struct {
	secure         bool
	maxConnections int
}

type signallingListener struct {
	net.Listener
	accepted chan<- struct{}
}

func (l signallingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return conn, err
	}
	select {
	case l.accepted <- struct{}{}:
	default:
	}
	return conn, nil
}

func serveLoopback(t *testing.T, fixture runFixture, setup loopbackSetup) loopbackServer {
	t.Helper()
	return serveLoopbackWith(t, fixture, setup, keepFixture)
}

func serveLoopbackWith(t *testing.T, fixture runFixture, setup loopbackSetup, prepare func(*testing.T, serverFixture) serverFixture) loopbackServer {
	t.Helper()
	inner, err := new(net.ListenConfig).Listen(t.Context(), porttest.Network, porttest.Loopback)
	if err != nil {
		t.Fatalf("listen on the loopback: %v", err)
	}
	limited, err := connlimit.NewListener(inner, ConnectionLimits(setup.maxConnections), fixture.clock, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("limit the connections: %v", err)
	}
	fixture.gate.Marks = limited
	certificate, client := transportOf(t, setup.secure)
	served := prepare(t, serverWith(t, fixture, certificate))
	accepted := make(chan struct{}, setup.maxConnections)
	served.serve(t, signallingListener{
		Listener: limited,
		accepted: accepted,
	})
	return loopbackServer{
		serverFixture: served,
		address:       inner.Addr().String(),
		limited:       limited,
		secure:        client,
		accepted:      accepted,
	}
}

func transportOf(t *testing.T, secure bool) (*tls.Certificate, *tls.Config) {
	t.Helper()
	if !secure {
		return nil, nil
	}
	authority := tlstest.NewAuthority(t)
	issued := authority.Issue(t, tlstest.ServerName, x509.ExtKeyUsageServerAuth)
	certificate, err := tls.LoadX509KeyPair(issued.CertFile, issued.KeyFile)
	if err != nil {
		t.Fatalf("load the server pair: %v", err)
	}
	return &certificate, &tls.Config{
		RootCAs:    authority.Pool(),
		ServerName: porttest.LoopbackHost,
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{http1Protocol.String()},
	}
}

func dialLoopback(t *testing.T, address string, secure *tls.Config) (net.Conn, error) {
	t.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), porttest.Network, address)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	if deadline, bounded := t.Deadline(); bounded {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, errors.Join(fmt.Errorf("set the deadline: %w", err), conn.Close())
		}
	}
	if secure == nil {
		return conn, nil
	}
	secured := tls.Client(conn, secure)
	if err := secured.HandshakeContext(t.Context()); err != nil {
		return nil, errors.Join(fmt.Errorf("handshake: %w", err), conn.Close())
	}
	return secured, nil
}

func secureLoopback() loopbackSetup {
	return loopbackSetup{
		secure:         true,
		maxConnections: loopbackConnections,
	}
}
