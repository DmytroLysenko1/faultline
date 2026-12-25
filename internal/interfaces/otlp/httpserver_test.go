package otlp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tlstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	unreadBodyBytes       = 100 << 10
	sentBodyBytes         = 100
	overDrainLimitBytes   = MaxRecvMsgBytes + 1<<20
	expectContinue        = "Expect: 100-continue"
	chunkedTransfer       = "Transfer-Encoding: chunked"
	rateLimitedPerSecond  = 1
	httpRequestLine       = "%s %s HTTP/1.1\r\nHost: otlp\r\n"
	headerLine            = "%s\r\n"
	lastHeaderLine        = "%s\r\n\r\n"
	chunkFrame            = "%x\r\n%s\r\n"
	lastContentLengthLine = "Content-Length: %d\r\n\r\n"
	stopNever             = -1
	paddingHeaderName     = "X-Padding: "
	oversizedHeaderBytes  = 24 << 10
	overLimitHeaderBytes  = 24_576
	fittingHeaderBytes    = 17 << 10
	pipelinedConnections  = 20
	pipelinedRequests     = 8
	loopbackConnections   = 64
	h2cPreface            = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	spdyProtocol          = "spdy/3"
	expectUnknown         = "Expect: foo"
	refusedPerKind        = 10
	serverFailedEvent     = "otlp.http.server.failed"
	garbageHandshakes     = 500
	plainRequest          = "GET / HTTP/1.1\r\nHost: otlp\r\n\r\n"
	plainHTTPRefusal      = "HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n"
	garbageHandshake      = "not a TLS client hello\r\n\r\n"
	acceptFailurePrefix   = "http: Accept error"
	pipelinedFlood        = 64
	slowReadEvery         = 250 * time.Millisecond
	slowReads             = 4
	floodNewcomers        = 6
	unsentTailBytes       = 10
	brokenHeader          = "header without a colon"
	longestPublish        = 3 * time.Second
	briefPublish          = time.Millisecond
	justInTime            = time.Millisecond
	bodyWrittenAhead      = 1
	stalledBodyBytes      = 1000
	silentClientPatience  = time.Minute
	dripEvery             = time.Second
	keepAlivePause        = 5 * time.Second
	slowAuthentication    = 2 * time.Millisecond
	shutdownPollSlack     = time.Second
	fittingMessageBytes   = 16_000
	fittingHelloBytes     = 8_000
	handshakeLimitBytes   = 8_192
	fillingMessageBytes   = 20_000
	overfullMessageBytes  = 30_000
	tinyRecordBytes       = 100
	wholeTinyRecordsBytes = MaxHeaderListBytes / tinyRecordBytes * tinyRecordBytes
	exportsReadAhead      = 13
	fedPartBytes          = 19_000
	keyUpdatesInARow      = 16
	largeHelloProtocols   = 24
	largeProtocolBytes    = 250
	slowRecordBytes       = 4 << 10
	slowRecordPause       = 10 * time.Millisecond
	largestMessageBytes   = 256 << 10
	acceptFailure         = acceptFailurePrefix + ": accept tcp: too many open files; retrying in 5ms"
)

type pipeListener struct {
	*porttest.PipeListener
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		PipeListener: porttest.NewPipeListener(),
	}
}

func (l *pipeListener) connect(t *testing.T) net.Conn {
	t.Helper()
	conn, err := l.Connect(t.Context())
	if err != nil {
		t.Fatalf("connect over the pipe: %v", err)
	}
	return conn
}

func (l *pipeListener) dial(t *testing.T) *rawClient {
	t.Helper()
	return l.dialWith(t, nil)
}

func (l *pipeListener) dialWith(t *testing.T, secure *tls.Config) *rawClient {
	t.Helper()
	client := l.connect(t)
	if secure == nil {
		return newRawClient(t, client)
	}
	secured := tls.Client(client, secure)
	if err := secured.HandshakeContext(t.Context()); err != nil {
		t.Fatalf("handshake over the pipe: %v", err)
	}
	return newRawClient(t, secured)
}

func (c *rawClient) waitAtMost(patience time.Duration) {
	if err := c.conn.SetReadDeadline(time.Now().Add(patience)); err != nil {
		c.t.Fatalf("set the client read deadline: %v", err)
	}
}

type serverFixture struct {
	runFixture
	handler     *httpHandler
	server      *http.Server
	certificate *tls.Certificate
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
		runFixture:  fixture,
		handler:     handler,
		server:      server,
		certificate: certificate,
	}
}

func (f serverFixture) serve(t *testing.T, listener *connlimit.Listener) {
	t.Helper()
	ingest := &Ingest{
		guards: Guards{
			Certificate: f.certificate,
			HTTP:        listener,
		},
		httpServer: f.server,
	}
	served := make(chan error, 1)
	go func() {
		served <- ingest.ServeHTTP()
	}()
	t.Cleanup(func() {
		if err := f.server.Close(); err != nil {
			t.Errorf("close the server: %v", err)
		}
		if err := <-served; err != nil {
			t.Errorf("ServeHTTP ended with %v, want nil", err)
		}
	})
}

func (f serverFixture) servePipes(t *testing.T) *pipeListener {
	t.Helper()
	listener := newPipeListener()
	f.serve(t, otlptest.Limited(t, listener, ConnectionLimits(MaxMaxConnections), f.clock))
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
		client.hangUp()
		client.writers.Wait()
	})
	return client
}

func (c *rawClient) hangUp() {
	if err := c.conn.Close(); err != nil && !closedByThePeer(err) {
		c.t.Errorf("close the client conn: %v", err)
	}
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

func (c *rawClient) sendBytes(writes ...[]byte) {
	c.writers.Go(func() {
		for _, stream := range writes {
			if _, err := c.conn.Write(stream); err != nil {
				return
			}
		}
	})
}

type answer struct {
	Status     int
	RetryAfter string
	Closes     bool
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
			Closes:     response.Close,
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
		fmt.Fprintf(&stream, headerLine, header)
	}
	if r.chunked {
		fmt.Fprintf(&stream, lastHeaderLine, chunkedTransfer)
		stream.Write(chunkedBytes(r.body, r.streaming))
		return stream.Bytes()
	}
	fmt.Fprintf(&stream, lastContentLengthLine, max(r.declared, len(r.body)))
	stream.Write(r.body)
	return stream.Bytes()
}

func chunkedBytes(body []byte, streaming bool) []byte {
	var stream bytes.Buffer
	if len(body) > 0 {
		fmt.Fprintf(&stream, chunkFrame, len(body), body)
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

func panickingAuthenticator(context.Context, string) (ingestauth.Principal, error) {
	panic(panicSecret)
}

type panickingReader struct{}

func (panickingReader) Read([]byte) (int, error) {
	panic(panicSecret)
}

type connectionOutcome struct {
	Statuses    []int
	Announced   []int
	ClosedAfter time.Duration
	Panics      uint64
	InUse       int
}

type connectionCase struct {
	name     string
	prepare  func(t *testing.T, fixture serverFixture) serverFixture
	requests func(t *testing.T) []rawRequest
	want     connectionOutcome
}

func keepFixture(_ *testing.T, fixture serverFixture) serverFixture {
	return fixture
}

func connectionOutcomeOf(t *testing.T, args connectionCase) connectionOutcome {
	t.Helper()
	fixture := args.prepare(t, serverOf(t, newRunFixture(t, acceptFunc(accepting))))
	client := fixture.servePipes(t).dial(t)
	started := time.Now()
	client.send(args.requests(t)...)
	answers := client.answers(stopNever)
	return connectionOutcome{
		Statuses:    statusesOf(answers),
		Announced:   announcedBy(answers),
		ClosedAfter: time.Since(started),
		Panics:      fixture.export.events.panicCount.Load(),
		InUse:       fixture.gate.Stats().InUse,
	}
}

func announcedBy(answers []answer) []int {
	return statusesOf(slices.DeleteFunc(slices.Clone(answers), func(read answer) bool {
		return !read.Closes
	}))
}

func closedAt(codes ...int) connectionOutcome {
	return connectionOutcome{
		Statuses:  codes,
		Announced: codes[len(codes)-1:],
	}
}

func openFor(codes ...int) connectionOutcome {
	return connectionOutcome{
		Statuses:    codes,
		ClosedAfter: MaxConnectionIdle,
	}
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

func asChunked(request rawRequest) rawRequest {
	request.chunked = true
	return request
}

func asStillStreaming(request rawRequest) rawRequest {
	request.chunked = true
	request.streaming = true
	return request
}

func expectingContinue(request rawRequest) rawRequest {
	request.headers = append(request.headers, expectContinue)
	return request
}

func expectingUnknown(request rawRequest) rawRequest {
	request.headers = append(request.headers, expectUnknown)
	return request
}

func sendingABrokenHeader(request rawRequest) rawRequest {
	request.headers = append(request.headers, brokenHeader)
	return request
}

func closedConnectionCases() []connectionCase {
	return []connectionCase{
		{
			name:     "401 with an unread body",
			prepare:  keepFixture,
			requests: requestsOf(unauthenticated(unreadOf(http.MethodPost, tracesPath.String()))),
			want:     closedAt(http.StatusUnauthorized),
		},
		{
			name:     "404 with an unread body",
			prepare:  keepFixture,
			requests: requestsOf(unreadOf(http.MethodPost, "/v1/logs")),
			want:     closedAt(http.StatusNotFound),
		},
		{
			name:     "PUT with an unread body",
			prepare:  keepFixture,
			requests: requestsOf(unreadOf(http.MethodPut, tracesPath.String())),
			want:     closedAt(http.StatusMethodNotAllowed),
		},
		{
			name:     "GET with an unread body",
			prepare:  keepFixture,
			requests: requestsOf(unreadOf(http.MethodGet, tracesPath.String())),
			want:     closedAt(http.StatusMethodNotAllowed),
		},
		{
			name:     "OPTIONS * with an unread body",
			prepare:  keepFixture,
			requests: requestsOf(unreadOf(http.MethodOptions, "*")),
			want:     closedAt(http.StatusNotFound),
		},
		{
			name:     "413 with a body over the drain limit",
			prepare:  keepFixture,
			requests: requestsOf(refusedMidBody(overTheDrainLimit)),
			want:     closedAt(http.StatusRequestEntityTooLarge),
		},
		{
			name:     "413 with a body that stops",
			prepare:  keepFixture,
			requests: requestsOf(refusedMidBody(thatStops)),
			want: connectionOutcome{
				Statuses:    []int{http.StatusRequestEntityTooLarge},
				Announced:   []int{http.StatusRequestEntityTooLarge},
				ClosedAfter: SlotHoldLimit,
			},
		},
		{
			name:     "404 with an unread chunked body still streaming",
			prepare:  keepFixture,
			requests: requestsOf(asStillStreaming(unreadOf(http.MethodPost, "/v1/logs"))),
			want:     closedAt(http.StatusNotFound),
		},
		{
			name:     "429 with a body over the drain limit",
			prepare:  rateLimitedServer,
			requests: exportThenOverDrain,
			want:     closedAt(http.StatusOK, http.StatusTooManyRequests),
		},
	}
}

func openConnectionCases() []connectionCase {
	return []connectionCase{
		{
			name:     "two exports with a content length",
			prepare:  keepFixture,
			requests: exportsOf(2, asIs),
			want:     openFor(http.StatusOK, http.StatusOK),
		},
		{
			name:     "two chunked exports",
			prepare:  keepFixture,
			requests: exportsOf(2, asChunked),
			want:     openFor(http.StatusOK, http.StatusOK),
		},
		{
			name:     "two exports expecting 100-continue",
			prepare:  keepFixture,
			requests: exportsOf(2, expectingContinue),
			want:     openFor(http.StatusContinue, http.StatusOK, http.StatusContinue, http.StatusOK),
		},
		{
			name:     "404 without a body, then an export",
			prepare:  keepFixture,
			requests: notFoundThenExport,
			want:     openFor(http.StatusNotFound, http.StatusOK),
		},
		{
			name:     "413 with a drained body",
			prepare:  keepFixture,
			requests: requestsOf(refusedMidBody(overTheLimit)),
			want:     openFor(http.StatusRequestEntityTooLarge),
		},
		{
			name:     "413 for a chunked body over the limit",
			prepare:  keepFixture,
			requests: requestsOf(refusedMidBody(chunkedOverTheLimit)),
			want:     openFor(http.StatusRequestEntityTooLarge),
		},
		{
			name:     "429 with a drained body",
			prepare:  rateLimitedServer,
			requests: exportsOf(3, asIs),
			want:     openFor(http.StatusOK, http.StatusTooManyRequests, http.StatusTooManyRequests),
		},
	}
}

func abortedConnectionCases() []connectionCase {
	return []connectionCase{
		{
			name:     "a panic while routing",
			prepare:  routePanicking,
			requests: requestsOf(unreadOf(http.MethodPost, tracesPath.String())),
			want: connectionOutcome{
				Panics: 1,
			},
		},
		{
			name:     "a panic before the handler",
			prepare:  muxPanicking,
			requests: requestsOf(unreadOf(http.MethodPost, tracesPath.String())),
			want: connectionOutcome{
				Panics: 1,
			},
		},
		{
			name:     "a panic while reading the body in run",
			prepare:  readPanicking,
			requests: requestsOf(unreadOf(http.MethodPost, tracesPath.String())),
			want: connectionOutcome{
				Panics: 1,
			},
		},
		{
			name:     "a panic in Execute",
			prepare:  receiving(executePanicking),
			requests: exportsOf(2, asIs),
			want: connectionOutcome{
				Panics: 1,
			},
		},
		{
			name:     "a poisoned batch",
			prepare:  receiving(batchPanicking),
			requests: exportsOf(2, asIs),
			want: connectionOutcome{
				Statuses:    []int{http.StatusBadRequest, http.StatusBadRequest},
				ClosedAfter: MaxConnectionIdle,
				Panics:      2,
			},
		},
		{
			name:     "503 from a watchdog that fired after the body ended",
			prepare:  watchdogAfterEOF,
			requests: exportsOf(2, asIs),
			want: connectionOutcome{
				Statuses:    []int{http.StatusServiceUnavailable},
				Announced:   []int{http.StatusServiceUnavailable},
				ClosedAfter: SlotHoldLimit,
			},
		},
		{
			name:     "503 from a watchdog that cut the body",
			prepare:  keepFixture,
			requests: requestsOf(partialOf(tracesPath.String())),
			want: connectionOutcome{
				Statuses:    []int{http.StatusServiceUnavailable},
				Announced:   []int{http.StatusServiceUnavailable},
				ClosedAfter: SlotHoldLimit,
			},
		},
		{
			name:     "a delivered answer whose write watchdog fired before it was stopped",
			prepare:  stalledAfterFlush,
			requests: exportsOf(2, asIs),
			want: connectionOutcome{
				Statuses:    []int{http.StatusOK},
				ClosedAfter: ConnectionTimeout,
			},
		},
		{
			name:     "503 while stopping",
			prepare:  stopping,
			requests: requestsOf(unreadOf(http.MethodPost, tracesPath.String())),
			want:     closedAt(http.StatusServiceUnavailable),
		},
	}
}

func unauthenticated(request rawRequest) rawRequest {
	request.headers = []string{contentTypeHeader.String() + ": " + protobufMediaType.String()}
	return request
}

func rateLimitedServer(t *testing.T, fixture serverFixture) serverFixture {
	t.Helper()
	fixture.runFixture = fixture.admittedBy(otlptest.Gate(t, AdmissionLimits(rateLimitedPerSecond)))
	fixture.handler.export.admission = fixture.gate
	return fixture
}

func rateSpentServer(t *testing.T, fixture serverFixture) serverFixture {
	t.Helper()
	fixture = rateLimitedServer(t, fixture)
	release, err := fixture.gate.Enter(otlptest.TokenID)
	if err != nil {
		t.Fatalf("spend the rate of the token: %v", err)
	}
	release()
	return fixture
}

func routePanicking(_ *testing.T, fixture serverFixture) serverFixture {
	options := DefaultOptions(logtest.Logger(fixture.logs), fixture.clock)
	fixture.handler.export.gate = NewTap(otlptest.AuthenticatorFunc(panickingAuthenticator), options)
	return fixture
}

func muxPanicking(_ *testing.T, fixture serverFixture) serverFixture {
	fixture.server.Handler = guardConnection(func(context.Context, httpExchange) {
		panic(panicSecret)
	}, fixture.export.events)
	return fixture
}

func readPanicking(_ *testing.T, fixture serverFixture) serverFixture {
	fixture.server.Handler = guardConnection(func(ctx context.Context, x httpExchange) {
		x.request.Body = io.NopCloser(panickingReader{})
		fixture.handler.serve(ctx, x)
	}, fixture.export.events)
	return fixture
}

func receiving(receiver acceptFunc) func(*testing.T, serverFixture) serverFixture {
	return func(_ *testing.T, fixture serverFixture) serverFixture {
		fixture.handler.export.receiver = receiver
		return fixture
	}
}

type readStopWriter struct {
	http.ResponseWriter
	stopped func()
}

func (w readStopWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w readStopWriter) SetReadDeadline(deadline time.Time) error {
	defer w.stopped()
	return http.NewResponseController(w.ResponseWriter).SetReadDeadline(deadline)
}

type stallingAfterEOF struct {
	io.ReadCloser
	stopped <-chan struct{}
}

func (s stallingAfterEOF) Read(buffer []byte) (int, error) {
	read, err := s.ReadCloser.Read(buffer)
	if errors.Is(err, io.EOF) {
		<-s.stopped
	}
	return read, err
}

func watchdogAfterEOF(_ *testing.T, fixture serverFixture) serverFixture {
	fixture.server.Handler = guardConnection(func(ctx context.Context, x httpExchange) {
		stopped := make(chan struct{})
		x.request.Body = stallingAfterEOF{
			ReadCloser: x.request.Body,
			stopped:    stopped,
		}
		x.writer = readStopWriter{
			ResponseWriter: x.writer,
			stopped: sync.OnceFunc(func() {
				close(stopped)
			}),
		}
		fixture.handler.serve(ctx, x)
	}, fixture.export.events)
	return fixture
}

type flushedThenStalled struct {
	http.ResponseWriter
	stopped chan struct{}
}

func (w flushedThenStalled) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w flushedThenStalled) FlushError() error {
	if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
		return err
	}
	<-w.stopped
	return nil
}

func (w flushedThenStalled) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		close(w.stopped)
	}
	return http.NewResponseController(w.ResponseWriter).SetWriteDeadline(deadline)
}

func stalledAfterFlush(_ *testing.T, fixture serverFixture) serverFixture {
	fixture.server.Handler = guardConnection(func(ctx context.Context, x httpExchange) {
		x.writer = flushedThenStalled{
			ResponseWriter: x.writer,
			stopped:        make(chan struct{}),
		}
		fixture.handler.serve(ctx, x)
	}, fixture.export.events)
	return fixture
}

func stopping(_ *testing.T, fixture serverFixture) serverFixture {
	fixture.handler.inFlight.close()
	return fixture
}

func exportThenOverDrain(t *testing.T) []rawRequest {
	t.Helper()
	overDrain := exportOf(t)
	overDrain.body = make([]byte, overDrainLimitBytes)
	overDrain.chunked = true
	return []rawRequest{exportOf(t), overDrain}
}

func notFoundThenExport(t *testing.T) []rawRequest {
	t.Helper()
	notFound := exportOf(t)
	offTheRoute(&notFound)
	notFound.body = nil
	return []rawRequest{notFound, exportOf(t)}
}

func TestAnUnreadBodyClosesTheConnectionWithoutLinger(t *testing.T) {
	var tests []connectionCase
	tests = append(tests, closedConnectionCases()...)
	tests = append(tests, openConnectionCases()...)
	tests = append(tests, abortedConnectionCases()...)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if diff := cmp.Diff(test.want, connectionOutcomeOf(t, test)); diff != "" {
					t.Errorf("connection (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func refusedMidBody(adjust func(request *rawRequest)) rawRequest {
	request := unreadOf(http.MethodPost, tracesPath.String())
	request.body = make([]byte, MaxRecvMsgBytes)
	adjust(&request)
	return request
}

func asText(request *rawRequest) {
	request.headers[0] = contentTypeHeader.String() + ": " + textMediaType
}

func overTheLimit(request *rawRequest) {
	request.body = make([]byte, MaxRecvMsgBytes+1)
}

func chunkedOverTheLimit(request *rawRequest) {
	request.chunked = true
	request.body = make([]byte, chunkedOverLimit)
}

func overTheDrainLimit(request *rawRequest) {
	request.body = make([]byte, overDrainLimitBytes)
}

func thatStops(request *rawRequest) {
	overTheLimit(request)
	request.declared = len(request.body)
	request.body = request.body[:sentBodyBytes]
}

func TestAPermanentRefusalReachesAClientThatSendsItsWholeBodyFirst(t *testing.T) {
	tests := []struct {
		name   string
		adjust func(request *rawRequest)
		want   int
	}{
		{
			name:   "415 for a media type",
			adjust: asText,
			want:   http.StatusUnsupportedMediaType,
		},
		{
			name: "415 for an encoding",
			adjust: func(request *rawRequest) {
				request.headers = append(request.headers, "Content-Encoding: br")
			},
			want: http.StatusUnsupportedMediaType,
		},
		{
			name:   "413 for a declared length",
			adjust: overTheLimit,
			want:   http.StatusRequestEntityTooLarge,
		},
		{
			name:   "413 for a chunked body",
			adjust: chunkedOverTheLimit,
			want:   http.StatusRequestEntityTooLarge,
		},
		{
			name: "400 for a body that is not gzip",
			adjust: func(request *rawRequest) {
				request.headers = append(request.headers, "Content-Encoding: gzip")
			},
			want: http.StatusBadRequest,
		},
	}
	for _, test := range tests {
		for _, setup := range []loopbackSetup{plainLoopback(), secureLoopback()} {
			t.Run(fmt.Sprintf("%s over TLS %t", test.name, setup.secure), func(t *testing.T) {
				server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), setup)
				client := server.dial(t)
				if _, err := client.conn.Write(refusedMidBody(test.adjust).encoded()); err != nil {
					t.Errorf("the server closed on a client that is still sending: %v", err)
				}
				if diff := cmp.Diff([]int{test.want}, client.statuses(1)); diff != "" {
					t.Errorf("statuses (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestAChunkedBodyOverTheLimitIsReadToItsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := serverOf(t, newRunFixture(t, acceptFunc(accepting))).servePipes(t).dial(t)
		request := refusedMidBody(chunkedOverTheLimit)
		sent := make(chan error, 1)
		client.writers.Go(func() {
			_, err := client.conn.Write(request.encoded())
			sent <- err
		})
		if diff := cmp.Diff([]int{http.StatusRequestEntityTooLarge}, client.statuses(1)); diff != "" {
			t.Errorf("statuses (-want +got):\n%s", diff)
		}
		if err := <-sent; err != nil {
			t.Errorf("the server closed on a client that is still sending: %v", err)
		}
	})
}

func TestAPanicBeforeTheHandlerIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := muxPanicking(t, serverOf(t, newRunFixture(t, acceptFunc(accepting))))
		client := fixture.servePipes(t).dial(t)
		client.send(unreadOf(http.MethodPost, tracesPath.String()))
		client.statuses(stopNever)
		want := []map[string]any{
			{
				"kind": handlerPanicKind,
				"type": stringPanicType,
			},
		}
		if diff := cmp.Diff(want, logtest.Picked(logtest.ErrorLines(t, fixture.logs), "kind", "type")); diff != "" {
			t.Errorf("error lines (-want +got):\n%s", diff)
		}
		if strings.Contains(fixture.logs.String(), panicSecret) {
			t.Error("the panic value reached the logs")
		}
	})
}

func TestARepeatedPanicOutsideRunLogsOncePerWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := muxPanicking(t, serverOf(t, newRunFixture(t, acceptFunc(accepting))))
		listener := fixture.servePipes(t)
		panicOnce := func() {
			client := listener.dial(t)
			client.send(unreadOf(http.MethodPost, tracesPath.String()))
			client.statuses(stopNever)
		}
		for range repeatedPanics {
			panicOnce()
		}
		fixture.clock.Advance(LogInterval)
		panicOnce()
		want := []map[string]any{
			{
				"kind":                handlerPanicKind,
				"suppressed_requests": float64(0),
			},
			{
				"kind":                handlerPanicKind,
				"suppressed_requests": float64(repeatedPanics - 1),
			},
		}
		if diff := cmp.Diff(want, logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "suppressed_requests")); diff != "" {
			t.Errorf("panics outside run in one window, then one in the next (-want +got):\n%s", diff)
		}
		if counted := fixture.export.events.panicCount.Load(); counted != repeatedPanics+1 {
			t.Errorf("%d panics counted, want %d", counted, repeatedPanics+1)
		}
	})
}

func awaitingContinue(request rawRequest) rawRequest {
	request = expectingContinue(request)
	request.declared = max(request.declared, len(request.body))
	request.body = nil
	return request
}

func TestHTTPExpectContinueGetsNoContinueWhenRejected(t *testing.T) {
	tests := []connectionCase{
		{
			name:     "401 for a missing token",
			prepare:  keepFixture,
			requests: requestsOf(awaitingContinue(unauthenticated(unreadOf(http.MethodPost, tracesPath.String())))),
			want:     closedAt(http.StatusUnauthorized),
		},
		{
			name:     "415 for a media type",
			prepare:  keepFixture,
			requests: requestsOf(awaitingContinue(refusedMidBody(asText))),
			want:     closedAt(http.StatusUnsupportedMediaType),
		},
		{
			name:     "413 for a declared length",
			prepare:  keepFixture,
			requests: requestsOf(awaitingContinue(refusedMidBody(overTheLimit))),
			want:     closedAt(http.StatusRequestEntityTooLarge),
		},
		{
			name:     "429 for a spent rate",
			prepare:  rateSpentServer,
			requests: exportsOf(1, awaitingContinue),
			want:     closedAt(http.StatusTooManyRequests),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if diff := cmp.Diff(test.want, connectionOutcomeOf(t, test)); diff != "" {
					t.Errorf("connection (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func firstTime(server *http.Server, awaited http.ConnState) <-chan struct{} {
	reached := make(chan struct{})
	reach := sync.OnceFunc(func() {
		close(reached)
	})
	server.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == awaited {
			reach()
		}
	}
	return reached
}

func TestTheLongestLegitimateExportStillGetsItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		publishing := acceptFunc(func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
			synctest.Sleep(longestPublish)
			return ingest.AcceptResult{}, nil
		})
		fixture := serverOf(t, newRunFixture(t, publishing))
		client := fixture.servePipes(t).dial(t)
		stream := exportOf(t).encoded()
		sent := len(stream) - unsentTailBytes
		client.sendBytes(stream[:sent])
		synctest.Sleep(SlotHoldLimit - justInTime)
		client.sendBytes(stream[sent:])
		synctest.Sleep(longestPublish + ConnectionTimeout - justInTime)
		if diff := cmp.Diff([]int{http.StatusOK}, client.statuses(1)); diff != "" {
			t.Errorf("an export held, published and read for as long as allowed (-want +got):\n%s", diff)
		}
	})
}

type unreadContinueCase struct {
	name     string
	prepare  func(t *testing.T, fixture serverFixture) serverFixture
	requests func(t *testing.T) []rawRequest
	want     unreadContinueOutcome
}

type unreadContinueOutcome struct {
	ClosedAfter   time.Duration
	Accepted      int
	AcceptedUnder error
	TooSlow       uint64
	InUse         int
	InFlight      int
}

func writingFor(limit time.Duration) func(*testing.T, serverFixture) serverFixture {
	return func(_ *testing.T, fixture serverFixture) serverFixture {
		fixture.server.WriteTimeout = limit
		return fixture
	}
}

func unreadContinueCases() []unreadContinueCase {
	return []unreadContinueCase{
		{
			name:     "100 Continue given up just before the slot hold limit",
			prepare:  writingFor(SlotHoldLimit - justInTime),
			requests: exportsOf(1, expectingContinue),
			want: unreadContinueOutcome{
				ClosedAfter:   SlotHoldLimit - justInTime,
				Accepted:      1,
				AcceptedUnder: context.Canceled,
			},
		},
		{
			name:     "100 Continue given up just after the slot hold limit",
			prepare:  writingFor(SlotHoldLimit + justInTime),
			requests: exportsOf(1, expectingContinue),
			want: unreadContinueOutcome{
				ClosedAfter: SlotHoldLimit + justInTime,
				TooSlow:     1,
			},
		},
		{
			name:     "429 instead of 100 Continue",
			prepare:  rateSpentServer,
			requests: exportsOf(1, expectingContinue),
			want: unreadContinueOutcome{
				ClosedAfter: ConnectionTimeout,
			},
		},
		{
			name:     "417 for an unknown expectation",
			prepare:  keepFixture,
			requests: exportsOf(1, expectingUnknown),
			want: unreadContinueOutcome{
				ClosedAfter: SlotHoldLimit,
			},
		},
		{
			name:     "400 for a header that does not parse",
			prepare:  keepFixture,
			requests: exportsOf(1, sendingABrokenHeader),
			want: unreadContinueOutcome{
				ClosedAfter: SlotHoldLimit,
			},
		},
	}
}

func TestAnAnswerOfTheServerItselfThatIsNeverReadHasAnEnd(t *testing.T) {
	for _, test := range unreadContinueCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				accepted := 0
				var acceptedUnder error
				counting := acceptFunc(func(ctx context.Context, _ ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
					accepted++
					acceptedUnder = ctx.Err()
					return ingest.AcceptResult{}, nil
				})
				fixture := test.prepare(t, serverOf(t, newRunFixture(t, counting)))
				closed := firstTime(fixture.server, http.StateClosed)
				client := fixture.servePipes(t).dial(t)
				started := time.Now()
				client.send(test.requests(t)...)
				select {
				case <-closed:
				case <-time.After(2 * SlotHoldLimit):
				}
				closedAfter := time.Since(started)
				synctest.Wait()
				stats := fixture.gate.Stats()
				got := unreadContinueOutcome{
					ClosedAfter:   closedAfter,
					Accepted:      accepted,
					AcceptedUnder: acceptedUnder,
					TooSlow:       stats.TooSlow,
					InUse:         stats.InUse,
					InFlight:      fixture.handlersInFlight(),
				}
				if diff := cmp.Diff(test.want, got, cmpopts.EquateErrors()); diff != "" {
					t.Errorf("a client that never reads (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type slowBodyOutcome struct {
	Answers     []answer
	ClosedAfter time.Duration
	TooSlow     uint64
	InUse       int
}

func TestHTTPSlowBodyFreesTheSlotWith503(t *testing.T) {
	tests := []struct {
		name  string
		shape func(rawRequest) rawRequest
		want  []answer
	}{
		{
			name:  "sent at once",
			shape: asIs,
			want: []answer{
				{
					Status: http.StatusServiceUnavailable,
					Closes: true,
				},
			},
		},
		{
			name:  "sent after 100 Continue",
			shape: expectingContinue,
			want: []answer{
				{
					Status: http.StatusContinue,
				},
				{
					Status: http.StatusServiceUnavailable,
					Closes: true,
				},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := serverOf(t, newRunFixture(t, acceptFunc(accepting)))
				client := fixture.servePipes(t).dial(t)
				started := time.Now()
				client.send(test.shape(partialOf(tracesPath.String())))
				answers := client.answers(stopNever)
				stats := fixture.gate.Stats()
				got := slowBodyOutcome{
					Answers:     answers,
					ClosedAfter: time.Since(started),
					TooSlow:     stats.TooSlow,
					InUse:       stats.InUse,
				}
				want := slowBodyOutcome{
					Answers:     test.want,
					ClosedAfter: SlotHoldLimit,
					TooSlow:     1,
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("slow body (-want +got):\n%s", diff)
				}
			})
		})
	}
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
				closed := firstTime(fixture.server, http.StateClosed)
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
	MaxHeaderValueCount          int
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
		MaxHeaderValueCount:          server.MaxHeaderValueCount,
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
		MaxHeaderValueCount:          500,
		ReadHeaderTimeout:            3 * time.Second,
		ReadTimeout:                  15 * time.Second,
		WriteTimeout:                 15 * time.Second,
		IdleTimeout:                  time.Minute,
		DisableGeneralOptionsHandler: true,
		HTTP1:                        true,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("server settings (-want +got):\n%s", diff)
	}
}

type serverErrorLevels struct {
	Handshakes []any
	Accepts    []any
}

func serverErrorLevelsOf(t *testing.T, logs *logtest.Buffer) serverErrorLevels {
	t.Helper()
	var got serverErrorLevels
	for _, line := range logs.All(t, serverFailedEvent) {
		text, _ := line["error"].(string)
		if strings.HasPrefix(text, handshakeFailurePrefix) {
			got.Handshakes = append(got.Handshakes, line[slog.LevelKey])
		}
		if strings.HasPrefix(text, acceptFailurePrefix) {
			got.Accepts = append(got.Accepts, line[slog.LevelKey])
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

type plaintextFloodOutcome struct {
	Answered int
	Held     int
	Refused  uint64
}

func floodWithPlaintext(t *testing.T, port httpPort, connections int) plaintextFloodOutcome {
	t.Helper()
	var answered int
	for range connections {
		client := newRawClient(t, port.inner.connect(t))
		client.sendBytes([]byte(plainRequest))
		if _, err := io.ReadFull(client.conn, make([]byte, len(plainHTTPRefusal))); err == nil {
			answered++
		}
	}
	stats := port.listener.Stats()
	return plaintextFloodOutcome{
		Answered: answered,
		Held:     stats.Open + stats.Unreleased,
		Refused:  stats.RefusedUnreleased,
	}
}

func TestPlaintextConnectionsStayCountedWhileTheLogIsStuck(t *testing.T) {
	port := serveHTTPPort(t, portFor(1, acceptingAll), true)
	port.fixture.stickTheLog(t)
	retained := ConnectionLimits(1).RetainedConnections()
	want := plaintextFloodOutcome{
		Answered: retained,
		Held:     retained,
		Refused:  uint64(retained),
	}
	if diff := cmp.Diff(want, floodWithPlaintext(t, port, 2*retained)); diff != "" {
		t.Errorf("plain HTTP on the TLS port with a stuck log (-want +got):\n%s", diff)
	}
}

func TestHTTPServerErrorsAreThrottledButAcceptErrorsStayVisible(t *testing.T) {
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), secureLoopback())
	for range garbageHandshakes {
		sendGarbageHandshake(t, server.address)
	}
	server.server.ErrorLog.Print(acceptFailure)
	want := serverErrorLevels{
		Handshakes: []any{logtest.LevelWarn},
		Accepts:    []any{logtest.LevelError},
	}
	if diff := cmp.Diff(want, serverErrorLevelsOf(t, server.logs)); diff != "" {
		t.Errorf("levels of the server errors after %d garbage handshakes (-want +got):\n%s", garbageHandshakes, diff)
	}
}

type failedHandshakeOutcome struct {
	ClosedAfter time.Duration
	Taken       int
	Answer      string
	Logged      int
}

type failedHandshakeCase struct {
	name   string
	stream []byte
	want   failedHandshakeOutcome
}

func failedHandshakeCases() []failedHandshakeCase {
	plain := []byte(plainRequest)
	garbage := []byte(garbageHandshake)
	started := unfinishedClientHello(fittingHelloBytes)
	return []failedHandshakeCase{
		{
			name: "nothing sent",
			want: failedHandshakeOutcome{
				ClosedAfter: ConnectionTimeout,
				Logged:      1,
			},
		},
		{
			name:   "a client hello that never ends",
			stream: started,
			want: failedHandshakeOutcome{
				ClosedAfter: ConnectionTimeout,
				Taken:       len(started),
				Logged:      1,
			},
		},
		{
			name:   "a client hello over the handshake budget",
			stream: unfinishedClientHello(maxClientHelloBytes),
			want: failedHandshakeOutcome{
				Taken:  handshakeLimitBytes,
				Logged: 1,
			},
		},
		{
			name:   "garbage",
			stream: garbage,
			want: failedHandshakeOutcome{
				Taken:  len(garbage),
				Logged: 1,
			},
		},
		{
			name:   "plain HTTP",
			stream: plain,
			want: failedHandshakeOutcome{
				Taken:  len(plain),
				Answer: plainHTTPRefusal,
				Logged: 1,
			},
		},
	}
}

type spentBudgetOutcome struct {
	Taken   int
	First   error
	Refused bool
}

func TestABudgetedConnectionTakesExactlyItsBudget(t *testing.T) {
	client, server := net.Pipe()
	writer := newRawClient(t, client)
	writer.sendBytes(make([]byte, readBudgetBytes+1))
	budgeted := newBudgetConn(server, readBudgetBytes)
	buffer := make([]byte, readBudgetBytes+1)
	taken, first := budgeted.Read(buffer)
	_, err := budgeted.Read(buffer)
	got := spentBudgetOutcome{
		Taken:   taken,
		First:   first,
		Refused: errors.Is(err, errReadBudgetSpent),
	}
	want := spentBudgetOutcome{
		Taken:   readBudgetBytes,
		Refused: true,
	}
	if diff := cmp.Diff(want, got, cmpopts.EquateErrors()); diff != "" {
		t.Errorf("one byte over the budget (-want +got):\n%s", diff)
	}
}

func failHandshake(t *testing.T, port httpPort, stream []byte) failedHandshakeOutcome {
	t.Helper()
	client := newRawClient(t, port.inner.connect(t))
	started := time.Now()
	var taken int
	client.writers.Go(func() {
		taken, _ = client.conn.Write(stream)
	})
	answered, err := io.ReadAll(client.conn)
	if err != nil {
		t.Errorf("read until the server closes: %v", err)
	}
	closedAfter := time.Since(started)
	client.writers.Wait()
	synctest.Wait()
	return failedHandshakeOutcome{
		ClosedAfter: closedAfter,
		Taken:       taken,
		Answer:      string(answered),
		Logged:      len(serverErrorLevelsOf(t, port.fixture.logs).Handshakes),
	}
}

func TestAFailedHandshakeEndsTheConnection(t *testing.T) {
	for _, test := range failedHandshakeCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, acceptingAll), true)
				if diff := cmp.Diff(test.want, failHandshake(t, port, test.stream)); diff != "" {
					t.Errorf("failed handshake (-want +got):\n%s", diff)
				}
			})
		})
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

func signalNewConnections(server *http.Server, accepted chan<- struct{}) {
	server.ConnState = func(_ net.Conn, state http.ConnState) {
		if state != http.StateNew {
			return
		}
		select {
		case accepted <- struct{}{}:
		default:
		}
	}
}

func plainLoopback() loopbackSetup {
	return loopbackSetup{
		maxConnections: loopbackConnections,
	}
}

func serveLoopback(t *testing.T, fixture runFixture, setup loopbackSetup) loopbackServer {
	t.Helper()
	inner := porttest.Listen(t)
	limited := otlptest.Limited(t, inner, ConnectionLimits(setup.maxConnections), fixture.clock)
	fixture = fixture.behind(limited)
	certificate, client := transportOf(t, setup.secure)
	served := serverWith(t, fixture, certificate)
	accepted := make(chan struct{}, setup.maxConnections)
	signalNewConnections(served.server, accepted)
	served.serve(t, limited)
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
	if kind == refusedBodyTooLarge {
		return awaitingContinue(refusedMidBody(overTheLimit))
	}
	request := exportOf(t)
	asText(&request)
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
		Admitted: server.gate.Stats().Admitted,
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
	if diff := cmp.Diff(want, logtest.Picked(server.logs.All(t, otlptest.AuthRejectedEvent), "peer")); diff != "" {
		t.Errorf("auth rejections (-want +got):\n%s", diff)
	}
}

func padded(request rawRequest, paddingBytes int) rawRequest {
	request.headers = append(request.headers, paddingHeaderName+strings.Repeat("p", paddingBytes))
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

type pipelinedOutcome struct {
	Statuses    []int
	ClosedAfter time.Duration
}

type pipelinedCase struct {
	name   string
	first  func(t *testing.T) rawRequest
	second func(t *testing.T) rawRequest
	secure bool
	want   pipelinedOutcome
}

func exportWithAHeaderOf(size int) func(t *testing.T) rawRequest {
	return func(t *testing.T) rawRequest {
		t.Helper()
		return padded(exportOf(t), size)
	}
}

func exportOfExactlyTheLimit(t *testing.T) rawRequest {
	t.Helper()
	request := exportOf(t)
	request.body = requestOfExactlyTheLimit(t)
	return request
}

func getWithoutAToken(*testing.T) rawRequest {
	return rawRequest{
		method: http.MethodGet,
		target: tracesPath.String(),
	}
}

func bothPublished() pipelinedOutcome {
	return pipelinedOutcome{
		Statuses:    []int{http.StatusOK, http.StatusOK},
		ClosedAfter: 2*briefPublish + MaxConnectionIdle,
	}
}

func pipelinedCases() []pipelinedCase {
	return []pipelinedCase{
		{
			name:   "a 24 KiB header over plain TCP",
			first:  exportOf,
			second: exportWithAHeaderOf(oversizedHeaderBytes),
			want: pipelinedOutcome{
				Statuses:    []int{http.StatusOK},
				ClosedAfter: briefPublish,
			},
		},
		{
			name:   "a 24 KiB header over TLS",
			first:  exportOf,
			second: exportWithAHeaderOf(oversizedHeaderBytes),
			secure: true,
			want: pipelinedOutcome{
				Statuses:    []int{http.StatusOK, http.StatusBadRequest},
				ClosedAfter: briefPublish,
			},
		},
		{
			name:   "a 24 KiB header over TLS from a client without a token",
			first:  getWithoutAToken,
			second: exportWithAHeaderOf(oversizedHeaderBytes),
			secure: true,
			want: pipelinedOutcome{
				Statuses: []int{http.StatusMethodNotAllowed, http.StatusBadRequest},
			},
		},
		{
			name:   "a 17 KiB header over plain TCP",
			first:  exportOf,
			second: exportWithAHeaderOf(fittingHeaderBytes),
			want:   bothPublished(),
		},
		{
			name:   "a 17 KiB header over TLS",
			first:  exportOf,
			second: exportWithAHeaderOf(fittingHeaderBytes),
			secure: true,
			want:   bothPublished(),
		},
		{
			name:   "an export of 4 MiB over TLS",
			first:  exportOf,
			second: exportOfExactlyTheLimit,
			secure: true,
			want:   bothPublished(),
		},
	}
}

func publishingBriefly(context.Context, ingest.AcceptCommand) (ingest.AcceptResult, error) {
	synctest.Sleep(briefPublish)
	return ingest.AcceptResult{}, nil
}

func (p httpPort) dialInWholeRecords(t *testing.T, secure bool) *rawClient {
	t.Helper()
	conn := p.inner.connect(t)
	if !secure {
		return newRawClient(t, conn)
	}
	return newRawClient(t, dialRecords(t, conn, p.trusting))
}

func TestARequestReadAheadKeepsTheHeaderBudget(t *testing.T) {
	for _, test := range pipelinedCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, publishingBriefly), test.secure)
				closed := firstTime(port.fixture.server, http.StateClosed)
				client := port.dialInWholeRecords(t, test.secure)
				started := time.Now()
				client.send(test.first(t), test.second(t))
				statuses := client.statuses(stopNever)
				<-closed
				got := pipelinedOutcome{
					Statuses:    statuses,
					ClosedAfter: time.Since(started),
				}
				if diff := cmp.Diff(test.want, got); diff != "" {
					t.Errorf("a request read ahead of the answer before it (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func headerOfExactly(t *testing.T, request rawRequest, headerBytes int) rawRequest {
	t.Helper()
	missing := headerBytes - headerBytesOf(padded(request, 0))
	if missing < 0 {
		t.Fatalf("a header of %d bytes is %d too small for the request", headerBytes, -missing)
	}
	return padded(request, missing)
}

func headerBytesOf(request rawRequest) int {
	return len(request.encoded()) - len(request.body)
}

func splitAt(firstRecordBytes int) func(*recordConn, []byte) error {
	return inRecordsUntil(firstRecordBytes, firstRecordBytes)
}

func inRecordsUntil(recordBytes, fullFrom int) func(*recordConn, []byte) error {
	return func(records *recordConn, stream []byte) error {
		if err := inRecordsOf(recordBytes, 0)(records, stream[:fullFrom]); err != nil {
			return err
		}
		return inRecordsOf(maxRecordPayloadBytes, 0)(records, stream[fullFrom:])
	}
}

type splitHeaderCase struct {
	name        string
	warm        bool
	headerBytes int
	send        func(records *recordConn, stream []byte) error
	want        pipelinedOutcome
}

func splitHeaderCases() []splitHeaderCase {
	accepted := pipelinedOutcome{
		Statuses:    []int{http.StatusOK},
		ClosedAfter: briefPublish + MaxConnectionIdle,
	}
	return []splitHeaderCase{
		{
			name:        "the first request of 12000 header bytes after a record of 5000",
			headerBytes: 12_000,
			send:        splitAt(5_000),
			want:        accepted,
		},
		{
			name:        "the second request of 5000 header bytes after a record of 4096",
			warm:        true,
			headerBytes: 5_000,
			send:        splitAt(4_096),
			want:        bothPublished(),
		},
		{
			name:        "the first request of 16384 header bytes after records of 100",
			headerBytes: MaxHeaderListBytes,
			send:        inRecordsUntil(tinyRecordBytes, wholeTinyRecordsBytes),
			want:        accepted,
		},
		{
			name:        "the second request of 16384 header bytes after records of 100",
			warm:        true,
			headerBytes: MaxHeaderListBytes,
			send:        inRecordsUntil(tinyRecordBytes, wholeTinyRecordsBytes),
			want:        bothPublished(),
		},
		{
			name:        "the first request of 24576 header bytes after a record of 4096",
			headerBytes: overLimitHeaderBytes,
			send:        splitAt(4_096),
			want: pipelinedOutcome{
				Statuses: []int{http.StatusBadRequest},
			},
		},
		{
			name:        "the second request of 24576 header bytes after a record of 4096",
			warm:        true,
			headerBytes: overLimitHeaderBytes,
			send:        splitAt(4_096),
			want: pipelinedOutcome{
				Statuses:    []int{http.StatusOK, http.StatusBadRequest},
				ClosedAfter: briefPublish,
			},
		},
	}
}

func TestAHeaderSplitAcrossTLSRecordsIsJudgedByItsOwnBytes(t *testing.T) {
	for _, test := range splitHeaderCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, publishingBriefly), true)
				closed := firstTime(port.fixture.server, http.StateClosed)
				records := dialRecords(t, port.inner.connect(t), port.trusting)
				client := newRawClient(t, records)
				stream := headerOfExactly(t, exportOfExactlyTheLimit(t), test.headerBytes).encoded()
				started := time.Now()
				var statuses []int
				if test.warm {
					client.send(exportOf(t))
					statuses = client.statuses(1)
					synctest.Wait()
				}
				client.writers.Go(func() {
					if err := test.send(records, stream); err != nil && !closedByThePeer(err) {
						t.Errorf("send the export: %v", err)
					}
				})
				statuses = append(statuses, client.statuses(stopNever)...)
				<-closed
				got := pipelinedOutcome{
					Statuses:    statuses,
					ClosedAfter: time.Since(started),
				}
				if diff := cmp.Diff(test.want, got); diff != "" {
					t.Errorf("a header split across records (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func startingLate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		synctest.Sleep(briefPublish)
		next.ServeHTTP(writer, request)
	})
}

func acceptingUnlessCanceled(ctx context.Context, _ ingest.AcceptCommand) (ingest.AcceptResult, error) {
	return ingest.AcceptResult{}, ctx.Err()
}

type readBehindCase struct {
	name        string
	secure      bool
	headerBytes int
	writes      func(header, followers []byte) [][]byte
}

func inTwoWrites(header, followers []byte) [][]byte {
	return [][]byte{header, followers}
}

func inOneWrite(header, followers []byte) [][]byte {
	return [][]byte{slices.Concat(header, followers)}
}

func readBehindCases() []readBehindCase {
	return []readBehindCase{
		{
			name:        "over TLS false",
			headerBytes: 5_000,
			writes:      inTwoWrites,
		},
		{
			name:        "over TLS true",
			secure:      true,
			headerBytes: 5_000,
			writes:      inTwoWrites,
		},
		{
			name:        "the largest header in one write over TLS false",
			headerBytes: MaxHeaderListBytes,
			writes:      inOneWrite,
		},
		{
			name:        "the largest header in one write over TLS true",
			secure:      true,
			headerBytes: MaxHeaderListBytes,
			writes:      inOneWrite,
		},
	}
}

func TestAnEmptyExportKeepsTheExportsReadBehindItsHeader(t *testing.T) {
	for _, test := range readBehindCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, acceptingUnlessCanceled), test.secure)
				port.fixture.server.Handler = startingLate(port.fixture.server.Handler)
				empty := exportOf(t)
				empty.body = nil
				client := port.dialInWholeRecords(t, test.secure)
				header := headerOfExactly(t, empty, test.headerBytes).encoded()
				followers := append(exportOfExactlyTheLimit(t).encoded(), exportOf(t).encoded()...)
				client.sendBytes(test.writes(header, followers)...)
				want := []int{http.StatusOK, http.StatusOK, http.StatusOK}
				if diff := cmp.Diff(want, client.statuses(len(want))); diff != "" {
					t.Errorf("an empty export and two behind it (-want +got):\n%s", diff)
				}
			})
		})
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

func stalledExport(t *testing.T) []byte {
	t.Helper()
	request := exportOf(t)
	request.body = make([]byte, bodyWrittenAhead)
	request.declared = stalledBodyBytes
	return request.encoded()
}

type unfinishedMessageOutcome struct {
	InFlight   int
	Open       int
	OverBudget int64
}

type unfinishedStream func(t *testing.T, records *recordConn) error

type unfinishedMessageCase struct {
	name   string
	stream unfinishedStream
	want   func(connections int) unfinishedMessageOutcome
}

func messageOf(size int) unfinishedStream {
	return func(_ *testing.T, records *recordConn) error {
		return records.writeUnfinishedCertificate(size)
	}
}

func messageInsideAnExport(size int) unfinishedStream {
	return messageAfter(stalledExport, size)
}

func messageAfter(request func(*testing.T) []byte, size int) unfinishedStream {
	return func(t *testing.T, records *recordConn) error {
		t.Helper()
		if _, err := records.Write(request(t)); err != nil {
			return err
		}
		return records.writeUnfinishedCertificate(size)
	}
}

func wholeExport(t *testing.T) []byte {
	t.Helper()
	return exportOf(t).encoded()
}

func connectionsLeft(open, inFlight int) func(int) unfinishedMessageOutcome {
	return func(connections int) unfinishedMessageOutcome {
		return unfinishedMessageOutcome{
			InFlight: inFlight * connections,
			Open:     open * connections,
		}
	}
}

func unfinishedMessageCases() []unfinishedMessageCase {
	return []unfinishedMessageCase{
		{
			name:   "that fits, before a request",
			stream: messageOf(fittingMessageBytes),
			want:   connectionsLeft(1, 0),
		},
		{
			name:   "half as large again as the budget, before a request",
			stream: messageOf(overfullMessageBytes),
			want:   connectionsLeft(0, 0),
		},
		{
			name:   "of 256 KiB, before a request",
			stream: messageOf(largestMessageBytes),
			want:   connectionsLeft(0, 0),
		},
		{
			name:   "that fits, inside a request",
			stream: messageInsideAnExport(fittingMessageBytes),
			want:   connectionsLeft(1, 1),
		},
		{
			name:   "that fills the budget, inside a request",
			stream: messageInsideAnExport(fillingMessageBytes),
			want:   connectionsLeft(1, 1),
		},
		{
			name:   "of 256 KiB, inside a request",
			stream: messageInsideAnExport(largestMessageBytes),
			want:   connectionsLeft(0, 0),
		},
	}
}

func drainAnswers(t *testing.T, client net.Conn) {
	t.Helper()
	if _, err := io.Copy(io.Discard, client); err != nil && !closedByThePeer(err) {
		t.Errorf("read what the server answers: %v", err)
	}
}

type legalTraffic struct {
	name string
	send func(records *recordConn, stream []byte) error
}

func inRecordsOf(size int, pause time.Duration) func(*recordConn, []byte) error {
	return func(records *recordConn, stream []byte) error {
		for part := range slices.Chunk(stream, size) {
			if _, err := records.Write(part); err != nil {
				return err
			}
			synctest.Sleep(pause)
		}
		return nil
	}
}

func withKeyUpdates(count int) func(*recordConn, []byte) error {
	return func(records *recordConn, stream []byte) error {
		for part := range slices.Chunk(stream, maxRecordPayloadBytes) {
			var sealed []byte
			for range count {
				sealed = append(sealed, records.sealKeyUpdate(updateNotRequested)...)
			}
			sealed = append(sealed, records.seal(dataRecord, part)...)
			if _, err := records.NetConn().Write(sealed); err != nil {
				return fmt.Errorf("write after %d key updates: %w", count, err)
			}
		}
		return nil
	}
}

func legalTraffics() []legalTraffic {
	return []legalTraffic{
		{
			name: "in records of 100 bytes",
			send: inRecordsOf(tinyRecordBytes, 0),
		},
		{
			name: "from a client that takes ten seconds",
			send: inRecordsOf(slowRecordBytes, slowRecordPause),
		},
		{
			name: "with a key update before every record",
			send: withKeyUpdates(1),
		},
		{
			name: "with sixteen key updates before every record",
			send: withKeyUpdates(keyUpdatesInARow),
		},
	}
}

func largestExports(t *testing.T) map[string]rawRequest {
	t.Helper()
	request := exportOfExactlyTheLimit(t)
	chunked := request
	chunked.chunked = true
	return map[string]rawRequest{
		"declared": request,
		"chunked":  chunked,
	}
}

func TestTheLargestExportPassesOverTLSTwice(t *testing.T) {
	for framing, request := range largestExports(t) {
		for _, traffic := range legalTraffics() {
			t.Run(framing+" "+traffic.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					port := serveHTTPPort(t, portFor(1, acceptingAll), true)
					records := dialRecords(t, port.inner.connect(t), port.trusting)
					client := newRawClient(t, records)
					client.writers.Go(func() {
						for range 2 {
							if err := traffic.send(records, request.encoded()); err != nil {
								t.Errorf("send the export: %v", err)
							}
						}
					})
					if diff := cmp.Diff([]int{http.StatusOK, http.StatusOK}, client.statuses(2)); diff != "" {
						t.Errorf("two exports of 4 MiB on one connection (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func TestTheFirstFullRecordBehindALargeClientHelloIsRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), true)
		offering := port.trusting.Clone()
		for index := range largeHelloProtocols {
			offering.NextProtos = append(offering.NextProtos, fmt.Sprintf("%0*d", largeProtocolBytes, index))
		}
		client := newRawClient(t, dialRecords(t, port.inner.connect(t), offering))
		client.send(exportOfExactlyTheLimit(t))
		if diff := cmp.Diff([]int{http.StatusOK}, client.statuses(1)); diff != "" {
			t.Errorf("an export behind a large client hello (-want +got):\n%s", diff)
		}
	})
}

func leaveAKeyUpdateAnswerUnread(t *testing.T, records *recordConn) {
	t.Helper()
	conn := records.NetConn()
	if _, err := conn.Write(records.sealKeyUpdate(updateRequested)); err != nil {
		t.Fatalf("ask for a key update: %v", err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
		t.Fatalf("read the first byte of the key update answer: %v", err)
	}
}

type unreadAnswerCase struct {
	name     string
	sent     func(t *testing.T) []byte
	answered int
	state    http.ConnState
	stop     func(ctx context.Context, server *http.Server) error
}

func closeServer(_ context.Context, server *http.Server) error {
	return server.Close()
}

func shutServerDown(ctx context.Context, server *http.Server) error {
	return server.Shutdown(ctx)
}

func nothing(*testing.T) []byte {
	return nil
}

func partOfAHeader(t *testing.T) []byte {
	t.Helper()
	return []byte(plainRequest)[:len(plainRequest)/2]
}

func unreadAnswerCases() []unreadAnswerCase {
	return []unreadAnswerCase{
		{
			name:  "close after the handshake",
			sent:  nothing,
			state: http.StateNew,
			stop:  closeServer,
		},
		{
			name:  "close inside a header",
			sent:  partOfAHeader,
			state: http.StateNew,
			stop:  closeServer,
		},
		{
			name:  "close inside a body",
			sent:  stalledExport,
			state: http.StateActive,
			stop:  closeServer,
		},
		{
			name:     "close between requests",
			sent:     wholeExport,
			answered: 1,
			state:    http.StateIdle,
			stop:     closeServer,
		},
		{
			name:     "shutdown between requests",
			sent:     wholeExport,
			answered: 1,
			state:    http.StateIdle,
			stop:     shutServerDown,
		},
	}
}

func TestAnUnreadKeyUpdateAnswerDoesNotHoldTheStop(t *testing.T) {
	for _, test := range unreadAnswerCases() {
		t.Run(test.name, func(t *testing.T) {
			port := serveHTTPPort(t, portFor(1, acceptingAll), true)
			reached := firstTime(port.fixture.server, test.state)
			records := dialRecords(t, port.inner.connect(t), port.trusting)
			client := newRawClient(t, records)
			client.sendBytes(test.sent(t))
			client.writers.Wait()
			client.statuses(test.answered)
			<-reached
			leaveAKeyUpdateAnswerUnread(t, records)
			stopped := make(chan error, 1)
			go func() {
				stopped <- test.stop(t.Context(), port.fixture.server)
			}()
			waittest.Eventually(t, "the server stops", func() bool {
				return len(stopped) > 0
			})
			if err := <-stopped; err != nil {
				t.Errorf("stop with an unread key update answer = %v, want nil", err)
			}
			waittest.Eventually(t, "the port forgets the connection", func() bool {
				return port.listener.Stats().Open == 0
			})
		})
	}
}

func TestAnUnreadKeyUpdateAnswerHoldsASlotOnlyUntilTheWriteLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), true)
		records := dialRecords(t, port.inner.connect(t), port.trusting)
		client := newRawClient(t, records)
		client.sendBytes(stalledExport(t))
		client.writers.Wait()
		leaveAKeyUpdateAnswerUnread(t, records)
		synctest.Wait()
		early := port.fixture.gate.Stats().InUse
		synctest.Sleep(SlotHoldLimit)
		got := []int{early, port.fixture.gate.Stats().InUse}
		if diff := cmp.Diff([]int{1, 0}, got); diff != "" {
			t.Errorf("slots in use before and after the write limit (-want +got):\n%s", diff)
		}
	})
}

func TestAnUnreadKeyUpdateAnswerHoldsAFullPortOnlyForTheActiveWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), true)
		records := dialRecords(t, port.inner.connect(t), port.trusting)
		client := newRawClient(t, records)
		client.sendBytes(wholeExport(t))
		client.writers.Wait()
		client.statuses(1)
		leaveAKeyUpdateAnswerUnread(t, records)
		stranger := bearerOf(otlptest.TokenOf(otlptest.StrangerID))
		early := port.newcomer(t, stranger)
		synctest.Sleep(ActiveTokenWindow)
		got := []exportVerdict{early, port.newcomer(t, stranger)}
		want := []exportVerdict{exportUnavailable, exportAccepted}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("newcomers before and after the active window (-want +got):\n%s", diff)
		}
	})
}

type unreadInAHeaderOutcome struct {
	OpenAfterTheHeaderLimit int
	Newcomer                exportVerdict
	WaitedFor               time.Duration
}

func TestAnUnreadKeyUpdateAnswerInsideAHeaderHoldsAFullPortOnlyUntilANewcomer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), true)
		records := dialRecords(t, port.inner.connect(t), port.trusting)
		client := newRawClient(t, records)
		client.sendBytes(partOfAHeader(t))
		client.writers.Wait()
		leaveAKeyUpdateAnswerUnread(t, records)
		synctest.Sleep(2 * ConnectionTimeout)
		open := port.listener.Stats().Open
		arrived := time.Now()
		got := unreadInAHeaderOutcome{
			OpenAfterTheHeaderLimit: open,
			Newcomer:                port.newcomer(t, bearerOf(otlptest.Token)),
			WaitedFor:               time.Since(arrived),
		}
		want := unreadInAHeaderOutcome{
			OpenAfterTheHeaderLimit: 1,
			Newcomer:                exportAccepted,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("a tokenless client that never reads the answer to its key update (-want +got):\n%s", diff)
		}
	})
}

type refusedStreamCase struct {
	name   string
	stream string
	want   int
}

func refusedStreamCases() []refusedStreamCase {
	return []refusedStreamCase{
		{
			name:   "a malformed host",
			stream: "GET / HTTP/1.1\r\nHost: two words\r\n\r\n",
			want:   http.StatusBadRequest,
		},
		{
			name:   "an unknown transfer encoding",
			stream: "POST / HTTP/1.1\r\nHost: otlp\r\nTransfer-Encoding: gzip\r\n\r\n",
			want:   http.StatusNotImplemented,
		},
	}
}

type tappedConn struct {
	net.Conn
	received bytes.Buffer
}

func (c *tappedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.received.Write(p[:n])
	return n, err
}

type closedAnswer struct {
	Status          int
	LastRecordBytes int
}

func readToTheClose(t *testing.T, port httpPort, stream string) closedAnswer {
	t.Helper()
	tapped := &tappedConn{
		Conn: port.inner.connect(t),
	}
	client := newRawClient(t, tls.Client(tapped, port.trusting))
	client.sendBytes([]byte(stream))
	response, err := http.ReadResponse(client.reader, nil)
	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	if err := discardBody(response); err != nil {
		t.Fatalf("read the body to the close: %v", err)
	}
	return closedAnswer{
		Status:          response.StatusCode,
		LastRecordBytes: lastRecordBytes(tapped.received.Bytes()),
	}
}

func TestAnAnswerEndedByTheCloseSaysGoodbyeOverTLS(t *testing.T) {
	for _, test := range refusedStreamCases() {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, acceptingAll), true)
				want := closedAnswer{
					Status:          test.want,
					LastRecordBytes: alertBytes + recordOverheadBytes,
				}
				if diff := cmp.Diff(want, readToTheClose(t, port, test.stream)); diff != "" {
					t.Errorf("an answer whose end is the close (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func leaveUnfinished(t *testing.T, port httpPort, stream unfinishedStream) {
	t.Helper()
	conn := port.inner.connect(t)
	records := dialRecords(t, conn, port.trusting)
	client := newRawClient(t, conn)
	client.writers.Go(func() {
		drainAnswers(t, conn)
	})
	client.writers.Go(func() {
		if err := stream(t, records); err != nil && !closedByThePeer(err) {
			t.Errorf("leave a message unfinished: %v", err)
		}
	})
	synctest.Wait()
}

func fillTwice(t *testing.T, port httpPort, connections int, leave func()) unfinishedMessageOutcome {
	t.Helper()
	before := heaptest.InUse()
	for range 2 * connections {
		leave()
	}
	grown := heaptest.InUse() - before
	budget := HTTPConnectionsHeapBytes(connections)
	t.Logf("%d bytes of heap per connection, budget %d", grown/int64(connections), budget/int64(connections))
	return unfinishedMessageOutcome{
		InFlight:   port.fixture.handlersInFlight(),
		Open:       port.listener.Stats().Open,
		OverBudget: max(0, grown-budget),
	}
}

func TestAnUnfinishedHandshakeMessageStaysWithinTheConnectionsBudget(t *testing.T) {
	for _, test := range unfinishedMessageCases() {
		for _, connections := range []int{DefaultAllMaxConnections, DefaultMaxConnections} {
			t.Run(fmt.Sprintf("%s, %d connections", test.name, connections), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					port := serveHTTPPort(t, portFor(connections, acceptingAll), true)
					got := fillTwice(t, port, connections, func() {
						leaveUnfinished(t, port, test.stream)
					})
					if diff := cmp.Diff(test.want(connections), got); diff != "" {
						t.Errorf("connections with an unfinished handshake message (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func feedBetweenAnswers(t *testing.T, port httpPort, request rawRequest) {
	t.Helper()
	conn := port.inner.connect(t)
	records := dialRecords(t, conn, port.trusting)
	client := newRawClient(t, records)
	client.send(slices.Repeat([]rawRequest{request}, exportsReadAhead)...)
	client.writers.Wait()
	parts := make(chan []byte, exportsReadAhead)
	defer close(parts)
	client.writers.Go(func() {
		for part := range parts {
			if _, err := conn.Write(records.seal(handshakeRecord, part)); err != nil {
				return
			}
		}
	})
	part := append(messageHeader(certificateMessage, maxCertificateBytes), make([]byte, fedPartBytes-messageHeaderBytes)...)
	for range exportsReadAhead {
		synctest.Wait()
		parts <- part
		part = make([]byte, fedPartBytes)
		synctest.Wait()
		client.statuses(1)
	}
	client.writers.Go(func() {
		client.statuses(stopNever)
	})
	synctest.Wait()
}

func TestAnUnfinishedHandshakeMessageFedBetweenAnswersStaysWithinTheConnectionsBudget(t *testing.T) {
	requests := map[string]func(*testing.T) rawRequest{
		"behind exports":                  exportOf,
		"behind requests without a token": getWithoutAToken,
	}
	for name, request := range requests {
		for _, connections := range []int{DefaultAllMaxConnections, DefaultMaxConnections} {
			t.Run(fmt.Sprintf("%d connections %s", connections, name), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					port := serveHTTPPort(t, portFor(connections, acceptingAll), true)
					got := fillTwice(t, port, connections, func() {
						feedBetweenAnswers(t, port, request(t))
					})
					if diff := cmp.Diff(connectionsLeft(0, 0)(connections), got); diff != "" {
						t.Errorf("connections fed with an unfinished handshake message (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func parsedExport(t *testing.T, stream []byte) *http.Request {
	t.Helper()
	request, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(stream)))
	if err != nil {
		t.Fatalf("parse the export: %v", err)
	}
	return request
}

func TestTheTrailersAreDroppedFromTheRequestTheServerKeeps(t *testing.T) {
	declaring := exportOf(t)
	declaring.chunked = true
	declaring.headers = append(declaring.headers, "Trailer: X-Late")
	tests := []struct {
		name   string
		stream []byte
		read   func(io.Reader) error
	}{
		{
			name:   "declared in the header of an unread body",
			stream: declaring.encoded(),
			read: func(io.Reader) error {
				return nil
			},
		},
		{
			name:   "sent behind a body that is read",
			stream: exportOfManyNames(t),
			read: func(body io.Reader) error {
				_, err := io.Copy(io.Discard, body)
				return err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			kept := parsedExport(t, test.stream)
			exchange := newHTTPExchange(t.Context(), nil, kept, newEvents(testOptions()))
			if err := test.read(exchange.request.Body); err != nil {
				t.Fatalf("read the body: %v", err)
			}
			if diff := cmp.Diff(http.Header(nil), kept.Trailer); diff != "" {
				t.Errorf("trailers kept with the request (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnfinishedClientHelloStaysWithinTheConnectionsBudget(t *testing.T) {
	for _, connections := range []int{DefaultAllMaxConnections, DefaultMaxConnections} {
		t.Run(fmt.Sprintf("%d connections", connections), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(connections, acceptingAll), true)
				got := fillTwice(t, port, connections, func() {
					newRawClient(t, port.inner.connect(t)).sendBytes(unfinishedClientHello(fittingHelloBytes))
					synctest.Wait()
				})
				if diff := cmp.Diff(connectionsLeft(1, 0)(connections), got); diff != "" {
					t.Errorf("connections with an unfinished client hello (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestEvictedHandlersWithAnUnfinishedHandshakeMessageStayWithinTheConnectionsBudget(t *testing.T) {
	for _, size := range []int{fillingMessageBytes, largestMessageBytes} {
		t.Run(fmt.Sprintf("message of %d bytes", size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				acceptor := newParkingAcceptor()
				acceptor.parking.Store(true)
				port := serveHTTPPort(t, portFor(DefaultAllMaxConnections, acceptor.accept), true)
				got := fillTwice(t, port, DefaultAllMaxConnections, func() {
					leaveUnfinished(t, port, messageAfter(wholeExport, size))
				})
				close(acceptor.release)
				want := unfinishedMessageOutcome{
					InFlight: 2 * DefaultAllMaxConnections,
					Open:     DefaultAllMaxConnections,
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("open and evicted connections with a running handler (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type abortOutcome struct {
	Statuses    []int
	Ended       bool
	ClosedAfter time.Duration
}

type abortCase struct {
	prepare func(*testing.T, serverFixture) serverFixture
	request rawRequest
	secure  bool
}

func abortOutcomeOf(t *testing.T, args abortCase) abortOutcome {
	t.Helper()
	certificate, secure := transportOf(t, args.secure)
	fixture := args.prepare(t, serverWith(t, newRunFixture(t, acceptFunc(accepting)), certificate))
	client := fixture.servePipes(t).dialWith(t, secure)
	client.waitAtMost(silentClientPatience)
	started := time.Now()
	client.send(args.request)
	answers, ended := client.exchange(stopNever)
	return abortOutcome{
		Statuses:    statusesOf(answers),
		Ended:       ended,
		ClosedAfter: time.Since(started),
	}
}

func TestAnAbortedRequestClosesBeforeTheClientSendsMore(t *testing.T) {
	stoppingText := partialOf(tracesPath.String())
	asText(&stoppingText)
	tests := []struct {
		name        string
		prepare     func(*testing.T, serverFixture) serverFixture
		request     rawRequest
		want        []int
		closedAfter time.Duration
	}{
		{
			name:    "404",
			prepare: keepFixture,
			request: partialOf("/v1/logs"),
			want:    []int{http.StatusNotFound},
		},
		{
			name:    "401",
			prepare: keepFixture,
			request: unauthenticated(partialOf(tracesPath.String())),
			want:    []int{http.StatusUnauthorized},
		},
		{
			name:        "429 with a body that stops",
			prepare:     rateSpentServer,
			request:     partialOf(tracesPath.String()),
			want:        []int{http.StatusTooManyRequests},
			closedAfter: SlotHoldLimit,
		},
		{
			name:        "415 with a body that stops",
			prepare:     keepFixture,
			request:     stoppingText,
			want:        []int{http.StatusUnsupportedMediaType},
			closedAfter: SlotHoldLimit,
		},
		{
			name:        "413 with a body that stops",
			prepare:     keepFixture,
			request:     refusedMidBody(thatStops),
			want:        []int{http.StatusRequestEntityTooLarge},
			closedAfter: SlotHoldLimit,
		},
		{
			name:    "503 while stopping",
			prepare: stopping,
			request: partialOf(tracesPath.String()),
			want:    []int{http.StatusServiceUnavailable},
		},
		{
			name:        "503 from the watchdog while the body is unread",
			prepare:     keepFixture,
			request:     partialOf(tracesPath.String()),
			want:        []int{http.StatusServiceUnavailable},
			closedAfter: SlotHoldLimit,
		},
		{
			name:    "a panic while routing",
			prepare: routePanicking,
			request: partialOf(tracesPath.String()),
		},
		{
			name:    "a panic while reading the body in run",
			prepare: readPanicking,
			request: partialOf(tracesPath.String()),
		},
	}
	for _, test := range tests {
		for _, secure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s over TLS %t", test.name, secure), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					got := abortOutcomeOf(t, abortCase{
						prepare: test.prepare,
						request: test.request,
						secure:  secure,
					})
					want := abortOutcome{
						Statuses:    test.want,
						Ended:       true,
						ClosedAfter: test.closedAfter,
					}
					if diff := cmp.Diff(want, got); diff != "" {
						t.Errorf("aborted request (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

func partialOf(target string) rawRequest {
	return rawRequest{
		method:   http.MethodPost,
		target:   target,
		headers:  exportHeaders(),
		body:     make([]byte, sentBodyBytes),
		declared: unreadBodyBytes,
	}
}

type unknownExpectationOutcome struct {
	Statuses []int
	Ended    bool
	Evicted  uint64
}

func TestAnUnknownExpectationWaitsForEviction(t *testing.T) {
	setup := plainLoopback()
	setup.maxConnections = 1
	server := serveLoopback(t, newRunFixture(t, acceptFunc(accepting)), setup)
	expecting := server.dial(t)
	server.waitAccepted(t)
	request := partialOf(tracesPath.String())
	request.headers = append(request.headers, expectUnknown)
	expecting.send(request)
	first := expecting.statuses(1)
	server.dial(t)
	server.waitAccepted(t)
	answers, ended := expecting.exchange(stopNever)
	got := unknownExpectationOutcome{
		Statuses: append(first, statusesOf(answers)...),
		Ended:    ended,
		Evicted:  server.limited.Stats().EvictedUnauthenticated,
	}
	want := unknownExpectationOutcome{
		Statuses: []int{http.StatusExpectationFailed},
		Ended:    true,
		Evicted:  1,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("unknown expectation (-want +got):\n%s", diff)
	}
}

func keepSilent(*rawClient) {}

func dripBytes(client *rawClient) {
	client.writers.Go(func() {
		for {
			synctest.Sleep(dripEvery)
			if _, err := client.conn.Write([]byte{0}); err != nil {
				return
			}
		}
	})
}

func exportsAnswered(t *testing.T, client *rawClient, exports int) {
	t.Helper()
	for range exports {
		client.send(exportOf(t))
		if diff := cmp.Diff([]int{http.StatusOK}, client.statuses(1)); diff != "" {
			t.Fatalf("an export before the request under test (-want +got):\n%s", diff)
		}
		synctest.Sleep(keepAlivePause)
	}
}

type unhandledCase struct {
	name        string
	request     []byte
	keepSending func(client *rawClient)
	want        []int
	endsAfter   time.Duration
}

func unhandledCases() []unhandledCase {
	expecting := expectingUnknown(partialOf(tracesPath.String()))
	return []unhandledCase{
		{
			name:        "417 and a body that stops",
			request:     expecting.encoded(),
			keepSending: keepSilent,
			want:        []int{http.StatusExpectationFailed},
			endsAfter:   SlotHoldLimit,
		},
		{
			name:        "417 and a chunked body that stops",
			request:     asStillStreaming(expecting).encoded(),
			keepSending: keepSilent,
			want:        []int{http.StatusExpectationFailed},
			endsAfter:   SlotHoldLimit,
		},
		{
			name:        "417 and a byte of the body every second",
			request:     expecting.encoded(),
			keepSending: dripBytes,
			want:        []int{http.StatusExpectationFailed},
			endsAfter:   SlotHoldLimit,
		},
		{
			name:        "a header that stops after a whole line",
			request:     []byte("POST /v1/traces HTTP/1.1\r\n"),
			keepSending: keepSilent,
			endsAfter:   ConnectionTimeout,
		},
	}
}

func TestARequestThatNeverReachesTheHandlerHasAnEnd(t *testing.T) {
	for _, test := range unhandledCases() {
		for _, exports := range []int{0, 1} {
			for _, secure := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s after %d exports over TLS %t", test.name, exports, secure), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						certificate, trusting := transportOf(t, secure)
						fixture := serverWith(t, newRunFixture(t, acceptFunc(accepting)), certificate)
						client := fixture.servePipes(t).dialWith(t, trusting)
						exportsAnswered(t, client, exports)
						client.waitAtMost(silentClientPatience)
						started := time.Now()
						client.sendBytes(test.request)
						test.keepSending(client)
						answers, ended := client.exchange(stopNever)
						got := abortOutcome{
							Statuses:    statusesOf(answers),
							Ended:       ended,
							ClosedAfter: time.Since(started),
						}
						want := abortOutcome{
							Statuses:    test.want,
							Ended:       true,
							ClosedAfter: test.endsAfter,
						}
						if diff := cmp.Diff(want, got); diff != "" {
							t.Errorf("a request the server answers itself (-want +got):\n%s", diff)
						}
					})
				})
			}
		}
	}
}

func TestABodyThatStopsAfterASlowHeaderIsAskedToRetry(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprintf("over TLS %t", secure), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				certificate, trusting := transportOf(t, secure)
				fixture := serverWith(t, newRunFixture(t, acceptFunc(accepting)), certificate)
				slow := otlptest.AuthenticatorFunc(func(ctx context.Context, token string) (ingestauth.Principal, error) {
					synctest.Sleep(slowAuthentication)
					return otlptest.AdmitToken(ctx, token)
				})
				fixture.handler.export.gate = NewTap(slow, DefaultOptions(logtest.Logger(fixture.logs), fixture.clock))
				client := fixture.servePipes(t).dialWith(t, trusting)
				client.waitAtMost(silentClientPatience)
				stream := partialOf(tracesPath.String()).encoded()
				started := time.Now()
				client.sendBytes(stream[:1])
				synctest.Sleep(ConnectionTimeout - justInTime)
				client.sendBytes(stream[1:])
				answers, ended := client.exchange(stopNever)
				got := abortOutcome{
					Statuses:    statusesOf(answers),
					Ended:       ended,
					ClosedAfter: time.Since(started),
				}
				want := abortOutcome{
					Statuses:    []int{http.StatusServiceUnavailable},
					Ended:       true,
					ClosedAfter: ConnectionTimeout - justInTime + slowAuthentication + SlotHoldLimit,
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("a body that stops after a header that took almost its limit (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAGracefulStopWaitsForAnUnknownExpectationOnlyUntilTheHoldLimit(t *testing.T) {
	tests := []struct {
		name     string
		patience time.Duration
		want     error
	}{
		{
			name:     "the hold limit passes",
			patience: SlotHoldLimit + shutdownPollSlack,
		},
		{
			name:     "the stop grace of the layer is shorter",
			patience: StopGrace,
			want:     context.DeadlineExceeded,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := serverOf(t, newRunFixture(t, acceptFunc(accepting)))
				client := fixture.servePipes(t).dial(t)
				client.send(expectingUnknown(partialOf(tracesPath.String())))
				client.statuses(1)
				ctx, cancel := context.WithTimeout(t.Context(), test.patience)
				defer cancel()
				if err := fixture.server.Shutdown(ctx); !errors.Is(err, test.want) {
					t.Errorf("shutdown beside a request answered 417 = %v, want %v", err, test.want)
				}
			})
		})
	}
}

func TestADeadlineThatCannotBeResetIsReportedAndTheRequestAnswered(t *testing.T) {
	fixture := newRunFixture(t, acceptFunc(accepting))
	writer := httptest.NewRecorder()
	request := tracesRequestOf(t, validExport(), bytes.NewReader(encodedSpans(t)))
	guardConnection(handlerOf(fixture).serve, fixture.export.events).ServeHTTP(writer, request)
	want := []map[string]any{
		{
			"error": "resume reading: feature not supported",
		},
		{
			"error": "resume writing: feature not supported",
		},
	}
	if diff := cmp.Diff(want, logtest.Picked(fixture.logs.All(t, "otlp.export.interrupted"), "error")); diff != "" {
		t.Errorf("reported deadlines (-want +got):\n%s", diff)
	}
	if writer.Code != http.StatusOK {
		t.Errorf("status %d, want 200", writer.Code)
	}
}

func bodyless(method, target, authorization string) rawRequest {
	return authorizedBy(rawRequest{
		method:  method,
		target:  target,
		headers: exportHeaders(),
	}, authorization)
}

type rejectedRequest struct {
	name    string
	request rawRequest
	status  int
}

func rejectedRequests() []rejectedRequest {
	return []rejectedRequest{
		{
			name:    "bad token",
			request: bodyless(http.MethodPost, tracesPath.String(), bearerOf(unparsableToken)),
			status:  http.StatusUnauthorized,
		},
		{
			name:    "unknown path",
			request: bodyless(http.MethodPost, "/v1/metrics", bearerOf(otlptest.Token)),
			status:  http.StatusNotFound,
		},
		{
			name:    "foreign method",
			request: bodyless(http.MethodGet, tracesPath.String(), bearerOf(otlptest.Token)),
			status:  http.StatusMethodNotAllowed,
		},
	}
}

func TestARejectedRequestDoesNotKeepAConnectionFresh(t *testing.T) {
	for _, tt := range rejectedRequests() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, acceptingAll), false)
				veteran := port.dialHTTP(t)
				mustAccept(t, veteran, bearerOf(otlptest.Token))
				for range quietPeriods {
					synctest.Sleep(withinTheWindow)
					veteran.send(tt.request)
					if diff := cmp.Diff([]int{tt.status}, veteran.statuses(1)); diff != "" {
						t.Fatalf("the rejected request (-want +got):\n%s", diff)
					}
				}
				got := portOutcome{
					Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
					Stats:    port.settled(),
				}
				if diff := cmp.Diff(veteranLapsed(), got); diff != "" {
					t.Errorf("rejected requests within every window (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func (c httpClient) readSlowly(t *testing.T, answers, status int) {
	t.Helper()
	for range answers {
		synctest.Sleep(slowReadEvery)
		if diff := cmp.Diff([]int{status}, c.statuses(1)); diff != "" {
			t.Fatalf("an answer of the pipeline (-want +got):\n%s", diff)
		}
	}
}

func pipelineOf(request rawRequest) []rawRequest {
	return slices.Repeat([]rawRequest{request}, pipelinedFlood)
}

type rejectFloodCase struct {
	rejectedRequest
	prepare  func(port httpPort)
	newcomer exportVerdict
}

func rejectFloodCases() []rejectFloodCase {
	var cases []rejectFloodCase
	for _, rejected := range rejectedRequests() {
		cases = append(cases, rejectFloodCase{
			rejectedRequest: rejected,
			prepare:         func(httpPort) {},
			newcomer:        exportAccepted,
		})
	}
	foreignMedia := bodyless(http.MethodPost, tracesPath.String(), bearerOf(otlptest.Token))
	foreignMedia.headers[0] = contentTypeHeader.String() + ": " + textMediaType
	return append(cases, rejectFloodCase{
		rejectedRequest: rejectedRequest{
			name:    "foreign media type",
			request: foreignMedia,
			status:  http.StatusUnsupportedMediaType,
		},
		prepare:  func(httpPort) {},
		newcomer: exportAccepted,
	}, rejectFloodCase{
		rejectedRequest: rejectedRequest{
			name:    "handler shutting down",
			request: bodyless(http.MethodPost, tracesPath.String(), bearerOf(otlptest.Token)),
			status:  http.StatusServiceUnavailable,
		},
		prepare: func(port httpPort) {
			port.fixture.handler.inFlight.close()
		},
		newcomer: exportUnavailable,
	})
}

func TestAPipelinedRejectFloodDoesNotKeepALapsedConnectionFresh(t *testing.T) {
	for _, tt := range rejectFloodCases() {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				port := serveHTTPPort(t, portFor(1, acceptingAll), false)
				veteran := port.dialHTTP(t)
				mustAccept(t, veteran, bearerOf(otlptest.Token))
				tt.prepare(port)
				synctest.Sleep(pastTheWindow)
				veteran.send(pipelineOf(tt.request)...)
				veteran.readSlowly(t, slowReads, tt.status)
				got := portOutcome{
					Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
					Stats:    port.settled(),
				}
				want := veteranLapsed()
				want.Newcomer = tt.newcomer
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("a newcomer beside a pipeline of rejected requests (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestARejectFloodOnALapsedTokenSparesAnHonestToken(t *testing.T) {
	type want struct {
		Newcomer exportVerdict
		Honest   []exportVerdict
		Stats    connlimit.Stats
	}
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(3, acceptingAll), false)
		flooding := port.dialHTTP(t)
		mustAccept(t, flooding, bearerOf(otlptest.Token))
		synctest.Sleep(pastTheWindow)
		honest := []portClient{port.dial(t), port.dial(t)}
		for _, client := range honest {
			mustAccept(t, client, bearerOf(otlptest.TokenOf(otlptest.StrangerID)))
		}
		flooding.send(pipelineOf(bodyless(http.MethodGet, tracesPath.String(), bearerOf(otlptest.Token)))...)
		flooding.readSlowly(t, slowReads, http.StatusMethodNotAllowed)
		got := want{
			Newcomer: port.newcomer(t, bearerOf(otlptest.Token)),
			Stats:    port.settled(),
		}
		for _, client := range honest {
			got.Honest = append(got.Honest, export(t, client, bearerOf(otlptest.TokenOf(otlptest.StrangerID))))
		}
		wanted := want{
			Newcomer: exportAccepted,
			Honest:   []exportVerdict{exportAccepted, exportAccepted},
			Stats: connlimit.Stats{
				Open:          2,
				Accepted:      4,
				EvictedLapsed: 1,
			},
		}
		if diff := cmp.Diff(wanted, got); diff != "" {
			t.Errorf("a full port with a flood on a lapsed token (-want +got):\n%s", diff)
		}
	})
}

func TestAPipelinedAuthenticatedFloodKeepsAConnectionFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := serveHTTPPort(t, portFor(1, acceptingAll), false)
		veteran := port.dialHTTP(t)
		veteran.send(pipelineOf(exportOf(t))...)
		veteran.readSlowly(t, int(pastTheWindow/slowReadEvery), http.StatusOK)
		var newcomers []exportVerdict
		for range floodNewcomers {
			newcomers = append(newcomers, port.newcomer(t, bearerOf(otlptest.Token)))
		}
		if diff := cmp.Diff(slices.Repeat([]exportVerdict{exportUnavailable}, floodNewcomers), newcomers); diff != "" {
			t.Errorf("newcomers beside a slowly read pipeline of exports (-want +got):\n%s", diff)
		}
		want := connlimit.Stats{
			Open:     1,
			Accepted: 1,
			Refused:  floodNewcomers,
		}
		if diff := cmp.Diff(want, port.settled()); diff != "" {
			t.Errorf("the port after the newcomers (-want +got):\n%s", diff)
		}
	})
}

func TestADrainingRefusalIsNeverLapsed(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprintf("tls %t", secure), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				setup := portFor(1, acceptingAll)
				setup.admission = AdmissionLimits(rateLimitedPerSecond)
				port := serveHTTPPort(t, setup, secure)
				draining := port.dialHTTP(t)
				mustAccept(t, draining, bearerOf(otlptest.Token))
				stream := exportOf(t).encoded()
				sent := len(stream) - unsentTailBytes
				draining.sendBytes(stream[:sent])
				synctest.Sleep(pastTheWindow)
				newcomer := port.newcomer(t, bearerOf(otlptest.Token))
				draining.sendBytes(stream[sent:])
				got := portOutcome{
					Newcomer: newcomer,
					Veteran:  <-draining.verdict(),
					Stats:    port.settled(),
				}
				want := newcomerRefused()
				want.Veteran = exportThrottled
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("a refusal draining its body for longer than the window (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheUnreleasedCapRefusesWhileBusyVictimsHold(t *testing.T) {
	type want struct {
		Evicted   []exportVerdict
		Refused   exportVerdict
		Surviving []exportVerdict
		Holding   connlimit.Stats
		Released  connlimit.Stats
	}
	synctest.Test(t, func(t *testing.T) {
		acceptor := newParkingAcceptor()
		port := serveHTTPPort(t, portFor(2, acceptor.accept), false)
		var inFlight []<-chan exportVerdict
		for range 4 {
			inFlight = append(inFlight, acceptor.park(t, port.dial(t), bearerOf(otlptest.Token)))
		}
		got := want{
			Evicted: []exportVerdict{<-inFlight[0], <-inFlight[1]},
			Refused: port.newcomer(t, bearerOf(otlptest.Token)),
			Holding: port.settled(),
		}
		close(acceptor.release)
		got.Surviving = []exportVerdict{<-inFlight[2], <-inFlight[3]}
		got.Released = port.settled()
		wanted := want{
			Evicted:   []exportVerdict{exportUnavailable, exportUnavailable},
			Refused:   exportUnavailable,
			Surviving: []exportVerdict{exportAccepted, exportAccepted},
			Holding: connlimit.Stats{
				Open:              2,
				Accepted:          4,
				EvictedOverShare:  2,
				RefusedUnreleased: 1,
				Unreleased:        2,
			},
			Released: connlimit.Stats{
				Open:              2,
				Accepted:          4,
				EvictedOverShare:  2,
				RefusedUnreleased: 1,
			},
		}
		if diff := cmp.Diff(wanted, got); diff != "" {
			t.Errorf("a full port whose evicted requests still run (-want +got):\n%s", diff)
		}
	})
}

func unchanged(*rawRequest) {}

func withoutHeaders(request *rawRequest) {
	request.headers = nil
}

func offTheRoute(request *rawRequest) {
	request.target = "/v1/logs"
}

func tracedExport(t *testing.T, adjust func(*rawRequest)) rawRequest {
	t.Helper()
	request := exportOf(t)
	request.body = spansOf(t, 2)
	adjust(&request)
	request.headers = append(request.headers, "traceparent: "+otlptest.Traceparent)
	return request
}

func TestHTTPEventsCarryTheCallerTraceID(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, fixture serverFixture) serverFixture
		adjust  func(*rawRequest)
		event   string
	}{
		{
			name:    "rejected spans",
			prepare: keepFixture,
			adjust:  unchanged,
			event:   otlptest.ExportRejectedEvent,
		},
		{
			name:    "a refused token",
			prepare: keepFixture,
			adjust:  withoutHeaders,
			event:   otlptest.AuthRejectedEvent,
		},
		{
			name:    "a refused path",
			prepare: keepFixture,
			adjust:  offTheRoute,
			event:   "otlp.http.refused",
		},
		{
			name:    "a panic outside the handler",
			prepare: muxPanicking,
			adjust:  unchanged,
			event:   "otlp.panic",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := tt.prepare(t, serverOf(t, newRunFixture(t, acceptFunc(rejectingAllButOne))))
				client := fixture.servePipes(t).dial(t)
				client.send(tracedExport(t, tt.adjust))
				client.answers(1)
				got := logtest.Values(fixture.logs.All(t, tt.event), "trace_id")
				if diff := cmp.Diff([]any{otlptest.TraceID}, got); diff != "" {
					t.Errorf("trace_id of %s (-want +got):\n%s", tt.event, diff)
				}
			})
		})
	}
}
