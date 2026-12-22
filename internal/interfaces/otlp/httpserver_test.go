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
	"slices"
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
	pipeNetwork          = "pipe"
	unreadBodyBytes      = 100 << 10
	sentBodyBytes        = 100
	chunkedTransfer      = "Transfer-Encoding: chunked"
	httpRequestLine      = "%s %s HTTP/1.1\r\nHost: otlp\r\n"
	headerLineEnd        = "\r\n"
	contentLengthLine    = "Content-Length: %d\r\n"
	stopNever            = -1
	paddingHeaderName    = "X-Padding: "
	oversizedHeaderBytes = 24 << 10
	fittingHeaderBytes   = 17 << 10
	pipelinedConnections = 20
	pipelinedRequests    = 8
	loopbackConnections  = 64
	h2cPreface           = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	spdyProtocol         = "spdy/3"
	refusedPerKind       = 10
	authRejectedEvent    = "otlp.auth.rejected"
	serverFailedEvent    = "otlp.http.server.failed"
	garbageHandshakes    = 500
	garbageHandshake     = "not a TLS client hello\r\n\r\n"
	acceptFailurePrefix  = "http: Accept error"
	acceptFailure        = acceptFailurePrefix + ": accept tcp: too many open files; retrying in 5ms"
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

func (c *rawClient) statuses(limit int) []int {
	return statusesOf(c.answers(limit))
}

func statusesOf(answers []answer) []int {
	var codes []int
	for _, read := range answers {
		codes = append(codes, read.Status)
	}
	return codes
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

func unauthenticated(request rawRequest) rawRequest {
	request.headers = []string{contentTypeHeader.String() + ": " + protobufMediaType.String()}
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

func plainLoopback() loopbackSetup {
	return loopbackSetup{
		maxConnections: loopbackConnections,
	}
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

func (s loopbackServer) dial(t *testing.T) *rawClient {
	t.Helper()
	conn, err := dialLoopback(t, s.address, s.secure)
	if err != nil {
		t.Fatalf("dial %s: %v", s.address, err)
	}
	return newRawClient(t, conn)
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

type handshakeOutcome struct {
	Handshake bool
	Protocol  string
	Statuses  []int
}

func handshakeWith(t *testing.T, shape func(*tls.Config)) handshakeOutcome {
	t.Helper()
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), secureLoopback())
	config := server.secure.Clone()
	shape(config)
	conn, err := dialLoopback(t, server.address, config)
	if err != nil {
		return handshakeOutcome{}
	}
	secured, isTLS := conn.(*tls.Conn)
	if !isTLS {
		t.Fatalf("dialled a %T, want a TLS connection", conn)
	}
	client := newRawClient(t, conn)
	client.send(exportOf(t))
	return handshakeOutcome{
		Handshake: true,
		Protocol:  secured.ConnectionState().NegotiatedProtocol,
		Statuses:  client.statuses(1),
	}
}

func TestHTTPRefusesTLS12(t *testing.T) {
	tests := []struct {
		name    string
		highest uint16
		want    handshakeOutcome
	}{
		{
			name:    "TLS 1.2 is refused",
			highest: tls.VersionTLS12,
		},
		{
			name:    "TLS 1.3 is served",
			highest: tls.VersionTLS13,
			want: handshakeOutcome{
				Handshake: true,
				Protocol:  http1Protocol.String(),
				Statuses:  []int{http.StatusOK},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := handshakeWith(t, func(config *tls.Config) {
				config.MaxVersion = test.highest
			})
			if diff := cmp.Diff(test.want, got); diff != "" {
				t.Errorf("handshake (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPSpeaksOnlyHTTP1(t *testing.T) {
	tests := []struct {
		name      string
		protocols []string
		want      handshakeOutcome
	}{
		{
			name:      "h2 and http/1.1 offered",
			protocols: []string{http2Protocol.String(), http1Protocol.String()},
			want: handshakeOutcome{
				Handshake: true,
				Protocol:  http1Protocol.String(),
				Statuses:  []int{http.StatusOK},
			},
		},
		{
			name: "no ALPN",
			want: handshakeOutcome{
				Handshake: true,
				Statuses:  []int{http.StatusOK},
			},
		},
		{
			name:      "only h2 offered",
			protocols: []string{http2Protocol.String()},
		},
		{
			name:      "only spdy/3 offered",
			protocols: []string{spdyProtocol},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := handshakeWith(t, func(config *tls.Config) {
				config.NextProtos = test.protocols
			})
			if diff := cmp.Diff(test.want, got); diff != "" {
				t.Errorf("handshake (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPRefusesAnH2CPreface(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), plainLoopback())
	client := server.dial(t)
	if _, err := io.WriteString(client.conn, h2cPreface); err != nil {
		t.Fatalf("write the h2c preface: %v", err)
	}
	if diff := cmp.Diff([]int{http.StatusNotFound}, client.statuses(stopNever)); diff != "" {
		t.Errorf("statuses (-want +got):\n%s", diff)
	}
}

type evictionOutcome struct {
	AuthenticatedStatuses []int
	SilentStatuses        []int
	SilentEnded           bool
	Evicted               uint64
}

func TestAnAuthenticatedHTTPConnectionIsNotEvictedFirst(t *testing.T) {
	setup := plainLoopback()
	setup.maxConnections = 2
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), setup)
	authenticated := server.dial(t)
	server.waitAccepted(t)
	authenticated.send(exportOf(t))
	first := authenticated.statuses(1)
	silent := server.dial(t)
	server.waitAccepted(t)
	server.dial(t)
	server.waitAccepted(t)
	silentAnswers, silentEnded := silent.exchange(stopNever)
	authenticated.send(exportOf(t))
	got := evictionOutcome{
		AuthenticatedStatuses: append(first, authenticated.statuses(1)...),
		SilentStatuses:        statusesOf(silentAnswers),
		SilentEnded:           silentEnded,
		Evicted:               server.limited.Stats().EvictedUnauthenticated,
	}
	want := evictionOutcome{
		AuthenticatedStatuses: []int{http.StatusOK, http.StatusOK},
		SilentEnded:           true,
		Evicted:               1,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("eviction (-want +got):\n%s", diff)
	}
}

func (s loopbackServer) waitAccepted(t *testing.T) {
	t.Helper()
	select {
	case <-s.accepted:
	case <-t.Context().Done():
		t.Fatal("the listener never handed the connection to the server")
	}
}

func refusedRequestOf(t *testing.T, kind httpRefusalKind) rawRequest {
	t.Helper()
	request := exportOf(t)
	if kind == refusedUnsupportedMediaType {
		request.headers = []string{
			contentTypeHeader.String() + ": " + jsonMediaType,
			"Authorization: " + bearerOf(otlptest.Token),
		}
		return request
	}
	request.declared = MaxRecvMsgBytes + 1
	return request
}

type refusalLog struct {
	Refused  [httpRefusalCount]uint64
	Records  []map[string]any
	Admitted uint64
}

func TestHTTPRefusalsCarryTheTokenAndThePeer(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), plainLoopback())
	peers := map[httpRefusalKind]string{}
	for _, kind := range []httpRefusalKind{refusedUnsupportedMediaType, refusedBodyTooLarge} {
		for range refusedPerKind {
			client := server.dial(t)
			client.send(refusedRequestOf(t, kind))
			client.statuses(1)
			if _, seen := peers[kind]; !seen {
				peers[kind] = client.conn.LocalAddr().String()
			}
		}
	}
	got := refusalLog{
		Records:  logtest.Picked(server.logs.All(t, refusedEvent), "reason", "token_id", "peer"),
		Admitted: server.gate.Admission.Stats().Admitted,
	}
	for kind := range httpRefusalCount {
		got.Refused[kind] = server.handler.events.refused[kind].Load()
	}
	want := refusalLog{
		Refused: [httpRefusalCount]uint64{
			refusedUnsupportedMediaType: refusedPerKind,
			refusedBodyTooLarge:         refusedPerKind,
		},
		Records: []map[string]any{
			{
				"reason":   "unsupported_media_type",
				"token_id": otlptest.TokenID,
				"peer":     peers[refusedUnsupportedMediaType],
			},
			{
				"reason":   "body_too_large",
				"token_id": otlptest.TokenID,
				"peer":     peers[refusedBodyTooLarge],
			},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("refusals (-want +got):\n%s", diff)
	}
}

func TestHTTPAuthRejectionsCarryThePeer(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), plainLoopback())
	client := server.dial(t)
	client.send(unauthenticated(exportOf(t)))
	statuses := client.statuses(1)
	want := []map[string]any{
		{
			"peer": client.conn.LocalAddr().String(),
		},
	}
	if diff := cmp.Diff([]int{http.StatusUnauthorized}, statuses); diff != "" {
		t.Errorf("statuses (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(want, logtest.Picked(server.logs.All(t, authRejectedEvent), "peer")); diff != "" {
		t.Errorf("auth rejections (-want +got):\n%s", diff)
	}
}

func padded(request rawRequest, headerBytes int) rawRequest {
	request.headers = append(request.headers, paddingHeaderName+strings.Repeat("p", headerBytes))
	return request
}

type budgetOutcome struct {
	Statuses []int
	Cut      bool
}

type budgetCase struct {
	name   string
	rounds func(t *testing.T) [][]rawRequest
	limit  int
	plain  budgetOutcome
	secure budgetOutcome
}

func budgetCases() []budgetCase {
	return []budgetCase{
		{
			name: "a 24 KiB header",
			rounds: func(t *testing.T) [][]rawRequest {
				return [][]rawRequest{{padded(exportOf(t), oversizedHeaderBytes)}}
			},
			limit: 2,
			plain: budgetOutcome{
				Cut: true,
			},
			secure: budgetOutcome{
				Statuses: []int{http.StatusBadRequest},
				Cut:      true,
			},
		},
		{
			name: "a 17 KiB header",
			rounds: func(t *testing.T) [][]rawRequest {
				return [][]rawRequest{{padded(exportOf(t), fittingHeaderBytes)}}
			},
			limit: 1,
			plain: budgetOutcome{
				Statuses: []int{http.StatusOK},
			},
			secure: budgetOutcome{
				Statuses: []int{http.StatusOK},
			},
		},
		{
			name: "an export, then a 24 KiB header",
			rounds: func(t *testing.T) [][]rawRequest {
				return [][]rawRequest{{exportOf(t)}, {padded(exportOf(t), oversizedHeaderBytes)}}
			},
			limit: 3,
			plain: budgetOutcome{
				Statuses: []int{http.StatusOK},
				Cut:      true,
			},
			secure: budgetOutcome{
				Statuses: []int{http.StatusOK, http.StatusBadRequest},
				Cut:      true,
			},
		},
		{
			name:   "two exports of nearly 4 MiB",
			rounds: largeExports,
			limit:  2,
			plain: budgetOutcome{
				Statuses: []int{http.StatusOK, http.StatusOK},
			},
			secure: budgetOutcome{
				Statuses: []int{http.StatusOK, http.StatusOK},
			},
		},
	}
}

func largeExports(t *testing.T) [][]rawRequest {
	t.Helper()
	large := exportOf(t)
	large.body = otlptest.Encode(t, otlptest.MinimalSpans(t))
	return [][]rawRequest{{large, large}}
}

func (c *rawClient) exchangeRounds(rounds [][]rawRequest, limit int) budgetOutcome {
	var answers []answer
	for _, round := range rounds[:len(rounds)-1] {
		c.send(round...)
		answers = append(answers, c.answers(len(round))...)
	}
	c.send(rounds[len(rounds)-1]...)
	last, cut := c.exchange(limit - len(answers))
	return budgetOutcome{
		Statuses: statusesOf(append(answers, last...)),
		Cut:      cut,
	}
}

func TestTheHeaderBudgetResetsPerRequest(t *testing.T) {
	for _, test := range budgetCases() {
		for _, setup := range []loopbackSetup{plainLoopback(), secureLoopback()} {
			want := test.plain
			if setup.secure {
				want = test.secure
			}
			t.Run(fmt.Sprintf("%s over TLS %t", test.name, setup.secure), func(t *testing.T) {
				rounds := test.rounds(t)
				server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), setup)
				client := server.dial(t)
				got := client.exchangeRounds(rounds, test.limit)
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("connection (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestTheHeaderBudgetHoldsForPipelinedConnections(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), plainLoopback())
	request := exportOf(t)
	request.method = http.MethodGet
	request.body = nil
	pipelined := make([]rawRequest, 0, pipelinedRequests)
	for range pipelinedRequests {
		pipelined = append(pipelined, request)
	}
	got := make([][]int, pipelinedConnections)
	var clients sync.WaitGroup
	for index := range pipelinedConnections {
		client := server.dial(t)
		clients.Go(func() {
			client.send(pipelined...)
			got[index] = client.statuses(pipelinedRequests)
		})
	}
	clients.Wait()
	want := make([][]int, pipelinedConnections)
	for index := range want {
		want[index] = slices.Repeat([]int{http.StatusMethodNotAllowed}, pipelinedRequests)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("pipelined statuses (-want +got):\n%s", diff)
	}
}
