package otlp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/recovery"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	malformedBearer  = "Bearer not-a-token"
	textMediaType    = "text/plain"
	bearerChallenge  = "Bearer"
	queryTokenParam  = "?access_token="
	handlerPanicKind = "handler"
	notAbortedText   = "<nil>"

	resourceSpansField = 1
	truncatedTag       = 0xff
)

type handlerOutcome struct {
	Status      int
	Challenge   string
	ContentType string
	BodyRead    int64
	Admitted    uint64
	Accepted    int64
	Recovered   string
}

type handlerCase struct {
	method        string
	target        string
	contentType   string
	authorization []string
}

func bearerOf(token string) string {
	return "Bearer " + token
}

func handlerOf(fixture runFixture) *httpHandler {
	options := DefaultOptions(logtest.Logger(fixture.logs), fixture.clock)
	return &httpHandler{
		export:   fixture.export,
		events:   newHTTPEvents(fixture.export.events, options),
		inFlight: newHandlersInFlight(),
		codec:    decodeCodec(fixture.export.events),
	}
}

func unguarded(handler *httpHandler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := request.Context()
		handler.serve(ctx, newHTTPExchange(ctx, writer, request, handler.export.events))
	})
}

func tracesRequestOf(t *testing.T, args handlerCase, body io.Reader) *http.Request {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), args.method, "http://otlp"+args.target, body)
	request.Header.Set(contentTypeHeader.String(), args.contentType)
	for _, value := range args.authorization {
		request.Header.Add(authorizationHeader, value)
	}
	return request
}

func validExport() handlerCase {
	return handlerCase{
		method:        http.MethodPost,
		target:        tracesPath.String(),
		contentType:   protobufMediaType.String(),
		authorization: []string{bearerOf(otlptest.Token)},
	}
}

func serveRecovering(handler http.Handler, writer http.ResponseWriter, request *http.Request) any {
	return recoveredFrom(func() {
		handler.ServeHTTP(writer, request)
	})
}

func recoveredText(recovered any) string {
	if recovered == nil {
		return notAbortedText
	}
	if isAbort(recovered) {
		return http.ErrAbortHandler.Error()
	}
	return recovery.Recovered(recovered).Type
}

func handleOnce(t *testing.T, args handlerCase, receiver acceptFunc) handlerOutcome {
	t.Helper()
	return handleBody(t, args, encodedSpans(t), receiver)
}

func handleBody(t *testing.T, args handlerCase, wire []byte, receiver acceptFunc) handlerOutcome {
	t.Helper()
	var accepted atomic.Int64
	fixture := newRunFixture(t, acceptFunc(func(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
		accepted.Add(1)
		return receiver(ctx, request)
	}))
	body := &countingReader{
		reader: bytes.NewReader(wire),
	}
	recorder := httptest.NewRecorder()
	recovered := serveRecovering(unguarded(handlerOf(fixture)), recorder, tracesRequestOf(t, args, body))
	return handlerOutcome{
		Status:      recorder.Code,
		Challenge:   recorder.Header().Get(authenticateHeader.String()),
		ContentType: recorder.Header().Get(contentTypeHeader.String()),
		BodyRead:    body.read.Load(),
		Admitted:    fixture.gate.Stats().Admitted,
		Accepted:    accepted.Load(),
		Recovered:   recoveredText(recovered),
	}
}

func TestHTTPRejectsBeforeReadingTheBody(t *testing.T) {
	tests := []struct {
		name          string
		contentType   string
		authorization []string
	}{
		{
			name:        "no authorization",
			contentType: protobufMediaType.String(),
		},
		{
			name:          "a malformed bearer",
			contentType:   protobufMediaType.String(),
			authorization: []string{malformedBearer},
		},
		{
			name:          "two authorization values, the first valid",
			contentType:   protobufMediaType.String(),
			authorization: []string{bearerOf(otlptest.Token), malformedBearer},
		},
		{
			name:        "no authorization and a text body",
			contentType: textMediaType,
		},
	}
	want := handlerOutcome{
		Status:      http.StatusUnauthorized,
		Challenge:   bearerChallenge,
		ContentType: protobufMediaType.String(),
		Recovered:   notAbortedText,
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			args := validExport()
			args.contentType = test.contentType
			args.authorization = test.authorization
			if diff := cmp.Diff(want, handleOnce(t, args, accepting)); diff != "" {
				t.Errorf("refused request (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPDecodeLimitsAre400(t *testing.T) {
	tests := []struct {
		name   string
		traces ptrace.Traces
	}{
		{
			name:   "too heavy",
			traces: otlptest.EmptySpans(MaxSpansPerRequest + 1),
		},
		{
			name:   "too deep",
			traces: otlptest.NestedValues(MaxNestingDepth + 1),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wire := otlptest.Encode(t, tt.traces)
			want := handlerOutcome{
				Status:      http.StatusBadRequest,
				ContentType: protobufMediaType.String(),
				BodyRead:    int64(len(wire)),
				Admitted:    1,
				Recovered:   notAbortedText,
			}
			if diff := cmp.Diff(want, handleBody(t, validExport(), wire, accepting)); diff != "" {
				t.Errorf("a request over a decode limit (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPRefusesAWrongMediaTypeWithoutTakingASlot(t *testing.T) {
	args := validExport()
	args.contentType = textMediaType
	want := handlerOutcome{
		Status:      http.StatusUnsupportedMediaType,
		ContentType: protobufMediaType.String(),
		BodyRead:    int64(len(encodedSpans(t))),
		Recovered:   notAbortedText,
	}
	if diff := cmp.Diff(want, handleOnce(t, args, accepting)); diff != "" {
		t.Errorf("request with a text body (-want +got):\n%s", diff)
	}
}

func TestHTTPRoutesOnlyPostV1Traces(t *testing.T) {
	tests := []struct {
		name   string
		method string
		target string
		want   handlerOutcome
	}{
		{
			name:   "POST /v1/traces",
			method: http.MethodPost,
			target: "/v1/traces",
			want: handlerOutcome{
				Status:      http.StatusOK,
				ContentType: protobufMediaType.String(),
				BodyRead:    int64(len(encodedSpans(t))),
				Admitted:    1,
				Accepted:    1,
				Recovered:   notAbortedText,
			},
		},
		{
			name:   "GET /v1/traces",
			method: http.MethodGet,
			target: "/v1/traces",
			want:   unreadRefusal(http.StatusMethodNotAllowed),
		},
		{
			name:   "PUT /v1/traces",
			method: http.MethodPut,
			target: "/v1/traces",
			want:   unreadRefusal(http.StatusMethodNotAllowed),
		},
	}
	for _, target := range []string{"/v1/traces/x", "/v1/tracesx", "/v1/logs", "/", "//v1/traces", "/v1/traces/../traces", "/V1/traces"} {
		tests = append(tests, struct {
			name   string
			method string
			target string
			want   handlerOutcome
		}{
			name:   "POST " + target,
			method: http.MethodPost,
			target: target,
			want:   unreadRefusal(http.StatusNotFound),
		})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			args := validExport()
			args.method = test.method
			args.target = test.target
			if diff := cmp.Diff(test.want, handleOnce(t, args, accepting)); diff != "" {
				t.Errorf("routed request (-want +got):\n%s", diff)
			}
		})
	}
}

func unreadRefusal(code int) handlerOutcome {
	return handlerOutcome{
		Status:      code,
		ContentType: protobufMediaType.String(),
		Recovered:   notAbortedText,
	}
}

func TestHTTPNeverAnswers200WithoutAPubAck(t *testing.T) {
	tests := []struct {
		name   string
		failed error
		want   int
	}{
		{
			name:   "a batch too large for the journal",
			failed: ingest.ErrBatchTooLarge,
			want:   http.StatusBadRequest,
		},
		{
			name:   "an overloaded journal",
			failed: ingest.ErrOverloaded,
			want:   http.StatusTooManyRequests,
		},
		{
			name:   "a write not attempted",
			failed: ingest.ErrNotAttempted,
			want:   http.StatusServiceUnavailable,
		},
		{
			name:   "an unavailable journal",
			failed: ingest.ErrUnavailable,
			want:   http.StatusServiceUnavailable,
		},
		{
			name:   "a batch that panicked",
			failed: ingest.ErrBatchPanicked,
			want:   http.StatusBadRequest,
		},
		{
			name:   "a command without records",
			failed: ingest.ErrNoRecords,
			want:   http.StatusInternalServerError,
		},
		{
			name:   "a cancelled request",
			failed: context.Canceled,
			want:   http.StatusServiceUnavailable,
		},
		{
			name:   "a request past its deadline",
			failed: context.DeadlineExceeded,
			want:   http.StatusGatewayTimeout,
		},
		{
			name:   "an unknown error",
			failed: errors.New("unknown journal failure"),
			want:   http.StatusInternalServerError,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outcome := handleOnce(t, validExport(), func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, test.failed
			})
			if outcome.Status != test.want {
				t.Errorf("status %d, want %d", outcome.Status, test.want)
			}
			if outcome.Accepted != 1 {
				t.Errorf("acceptor called %d times, want 1", outcome.Accepted)
			}
		})
	}
}

func TestHTTPNeverLogsTheBearer(t *testing.T) {
	const secretToken = "fl_secrettoken_must-not-leak-anywhere-in-the-logs"
	for _, authorization := range []string{bearerOf(secretToken), bearerOf(otlptest.Token)} {
		t.Run(authorization[:len(bearerChallenge)+4], func(t *testing.T) {
			fixture := newRunFixture(t, acceptFunc(accepting))
			args := validExport()
			args.target = tracesPath.String() + queryTokenParam + secretToken
			args.authorization = []string{authorization}
			request := tracesRequestOf(t, args, bytes.NewReader(encodedSpans(t)))
			serveRecovering(unguarded(handlerOf(fixture)), httptest.NewRecorder(), request)
			if values := request.Header.Values(authorizationHeader); len(values) != 0 {
				t.Errorf("authorization left in the request headers: %d values", len(values))
			}
			for _, secret := range []string{secretToken, strings.Repeat("A", 8)} {
				if strings.Contains(fixture.logs.String(), secret) {
					t.Errorf("logs carry the secret %q", secret)
				}
			}
		})
	}
}

type panickingWriter struct{}

func (panickingWriter) Header() http.Header {
	panic(panicSecret)
}

func (panickingWriter) WriteHeader(int) {}

func (panickingWriter) Write(body []byte) (int, error) {
	return len(body), nil
}

func (panickingWriter) EnableFullDuplex() error {
	return nil
}

type failingWriter struct {
	header http.Header
}

func (f failingWriter) Header() http.Header {
	return f.header
}

func (f failingWriter) WriteHeader(int) {}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, errClientGone
}

func (failingWriter) EnableFullDuplex() error {
	return nil
}

type handlerPanic struct {
	Recovered string
	Panics    uint64
	Records   []map[string]any
	Secret    bool
}

func TestAPanicOutsideRunIsLoggedByTypeOnly(t *testing.T) {
	tests := []struct {
		name   string
		writer http.ResponseWriter
		want   handlerPanic
	}{
		{
			name:   "a panic while answering",
			writer: panickingWriter{},
			want: handlerPanic{
				Recovered: http.ErrAbortHandler.Error(),
				Panics:    1,
				Records: []map[string]any{
					{
						"kind": handlerPanicKind,
						"type": stringPanicType,
					},
				},
			},
		},
		{
			name: "an abort from a failed write",
			writer: failingWriter{
				header: http.Header{},
			},
			want: handlerPanic{
				Recovered: http.ErrAbortHandler.Error(),
				Records:   []map[string]any{},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newRunFixture(t, acceptFunc(accepting))
			request := tracesRequestOf(t, validExport(), bytes.NewReader(encodedSpans(t)))
			guarded := guardConnection(handlerOf(fixture).serve, fixture.export.events)
			recovered := serveRecovering(guarded, test.writer, request)
			got := handlerPanic{
				Recovered: recoveredText(recovered),
				Panics:    fixture.export.events.panicCount.Load(),
				Records:   logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "type"),
				Secret:    strings.Contains(fixture.logs.String(), panicSecret),
			}
			if diff := cmp.Diff(test.want, got); diff != "" {
				t.Errorf("handler panic (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAPanicWhileAnsweringEndsTheBracketOnHTTP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newPipeListener()
		listener := otlptest.Limited(t, inner, ConnectionLimits(1), wallclock.System{})
		accepted := acceptingInBackground(t, listener)
		inner.dial(t)
		fixture := newRunFixture(t, acceptFunc(accepting)).behind(listener)
		request := tracesRequestOf(t, validExport(), bytes.NewReader(encodedSpans(t)))
		request = request.WithContext(connContext(request.Context(), <-accepted))
		guarded := guardConnection(handlerOf(fixture).serve, fixture.export.events)
		if diff := cmp.Diff(http.ErrAbortHandler.Error(), recoveredText(serveRecovering(guarded, panickingWriter{}, request))); diff != "" {
			t.Fatalf("the handler ended with (-want +got):\n%s", diff)
		}
		synctest.Sleep(pastTheWindow)
		inner.dial(t)
		synctest.Wait()
		want := connlimit.Stats{
			Open:          1,
			Unreleased:    1,
			Accepted:      2,
			EvictedLapsed: 1,
		}
		if diff := cmp.Diff(want, listener.Stats()); diff != "" {
			t.Errorf("a newcomer after a request that panicked while it was answered (-want +got):\n%s", diff)
		}
	})
}

func acceptingInBackground(t *testing.T, listener net.Listener) <-chan net.Conn {
	t.Helper()
	accepted := make(chan net.Conn, 2)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	t.Cleanup(func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close the listener: %v", err)
		}
		<-ended
	})
	return accepted
}

type unfinishedAnswer struct {
	name      string
	admission admission.Limits
	unsent    int
	answersIn time.Duration
	status    int
}

type besideAnswer struct {
	Newcomer exportVerdict
	Veteran  []int
	Stats    connlimit.Stats
}

func unfinishedAnswers() []unfinishedAnswer {
	return []unfinishedAnswer{
		{
			name:      "200",
			admission: AdmissionLimits(unlimitedRate),
			status:    http.StatusOK,
		},
		{
			name:      "429",
			admission: AdmissionLimits(rateLimitedPerSecond),
			status:    http.StatusTooManyRequests,
		},
		{
			name:      "429 with a body still to drain",
			admission: AdmissionLimits(rateLimitedPerSecond),
			unsent:    unsentTailBytes,
			status:    http.StatusTooManyRequests,
		},
		{
			name:      "503 for a slow body",
			admission: AdmissionLimits(unlimitedRate),
			unsent:    unsentTailBytes,
			answersIn: SlotHoldLimit,
			status:    http.StatusServiceUnavailable,
		},
	}
}

func (u unfinishedAnswer) evictionBeside(t *testing.T, secure bool) besideAnswer {
	t.Helper()
	setup := portFor(2, acceptingAll)
	setup.admission = u.admission
	port := serveHTTPPort(t, setup, secure)
	veteran := port.dialHTTP(t)
	mustAccept(t, veteran, bearerOf(otlptest.Token))
	stream := exportOf(t).encoded()
	sent := len(stream) - u.unsent
	veteran.sendBytes(stream[:sent])
	synctest.Sleep(u.answersIn + time.Second)
	mustAccept(t, port.dial(t), bearerOf(otlptest.Token))
	synctest.Sleep(time.Second)
	newcomer := port.newcomer(t, bearerOf(otlptest.TokenOf(otlptest.StrangerID)))
	beside := port.settled()
	if u.unsent > 0 {
		veteran.sendBytes(stream[sent:])
	}
	return besideAnswer{
		Newcomer: newcomer,
		Veteran:  veteran.statuses(stopNever),
		Stats:    beside,
	}
}

func TestAnAnswerThatIsNotFinishedKeepsItsConnection(t *testing.T) {
	for _, secure := range []bool{false, true} {
		for _, tt := range unfinishedAnswers() {
			t.Run(fmt.Sprintf("%s over TLS %t", tt.name, secure), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					want := besideAnswer{
						Newcomer: exportAccepted,
						Veteran:  []int{tt.status},
						Stats: connlimit.Stats{
							Open:             1,
							Accepted:         3,
							EvictedOverShare: 1,
						},
					}
					if diff := cmp.Diff(want, tt.evictionBeside(t, secure)); diff != "" {
						t.Errorf("a token over its share, its older answer unfinished (-want +got):\n%s", diff)
					}
				})
			})
		}
	}
}

type slotWatchingWriter struct {
	header http.Header
	inUse  func() int
	seen   []int
}

func (s *slotWatchingWriter) Header() http.Header {
	return s.header
}

func (s *slotWatchingWriter) WriteHeader(int) {
	s.seen = append(s.seen, s.inUse())
}

func (s *slotWatchingWriter) Write(body []byte) (int, error) {
	return len(body), nil
}

func TestHTTPReleasesTheSlotBeforeWriting(t *testing.T) {
	tests := []struct {
		name     string
		receiver acceptFunc
	}{
		{
			name:     "an accepted batch",
			receiver: accepting,
		},
		{
			name: "a refused batch",
			receiver: func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
				return ingest.AcceptResult{}, ingest.ErrOverloaded
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newRunFixture(t, test.receiver)
			writer := &slotWatchingWriter{
				header: http.Header{},
				inUse: func() int {
					return fixture.gate.Stats().InUse
				},
			}
			request := tracesRequestOf(t, validExport(), bytes.NewReader(encodedSpans(t)))
			serveRecovering(unguarded(handlerOf(fixture)), writer, request)
			if diff := cmp.Diff([]int{0}, writer.seen); diff != "" {
				t.Errorf("slots in use when the status was written (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPRefusesNewRequestsOnceStopping(t *testing.T) {
	fixture := newRunFixture(t, acceptFunc(accepting))
	handler := handlerOf(fixture)
	handler.inFlight.close()
	body := &countingReader{
		reader: bytes.NewReader(encodedSpans(t)),
	}
	recorder := httptest.NewRecorder()
	serveRecovering(unguarded(handler), recorder, tracesRequestOf(t, validExport(), body))
	want := handlerOutcome{
		Status:      http.StatusServiceUnavailable,
		ContentType: protobufMediaType.String(),
		Recovered:   notAbortedText,
	}
	got := handlerOutcome{
		Status:      recorder.Code,
		ContentType: recorder.Header().Get(contentTypeHeader.String()),
		BodyRead:    body.read.Load(),
		Admitted:    fixture.gate.Stats().Admitted,
		Recovered:   notAbortedText,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("request after stop (-want +got):\n%s", diff)
	}
	refusal := grpcStatusOf(t, recorder)
	if refusal.Code() != codes.Unavailable || refusal.Message() != "server is stopping, retry later" {
		t.Errorf("refusal = %v %q, want UNAVAILABLE that says the server is stopping", refusal.Code(), refusal.Message())
	}
}

func TestAnUndecodableBodyIsRefusedWithTheCodeOfItsPort(t *testing.T) {
	undecodable := otlptest.Message(resourceSpansField, []byte{truncatedTag})
	fixture := newRunFixture(t, acceptFunc(accepting))
	recorder := httptest.NewRecorder()
	unguarded(handlerOf(fixture)).ServeHTTP(recorder, tracesRequestOf(t, validExport(), bytes.NewReader(undecodable)))
	refusal := grpcStatusOf(t, recorder)
	want := httpRefusal{
		Status:  400,
		Code:    codes.InvalidArgument,
		Message: undecodableText,
	}
	got := httpRefusal{
		Status:  recorder.Code,
		Code:    refusal.Code(),
		Message: refusal.Message(),
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("undecodable body over http (-want +got):\n%s", diff)
	}
	synctest.Test(t, func(t *testing.T) {
		client := dialGRPCOf(t, serveIngest(t, portFor(1, acceptingAll)))
		request := &emptypb.Empty{}
		request.ProtoReflect().SetUnknown(undecodable)
		ctx := metadata.AppendToOutgoingContext(t.Context(), authorizationHeader, bearerOf(otlptest.Token))
		err := client.conn.Invoke(ctx, exportFullMethod, request, &emptypb.Empty{})
		if got := status.Code(err); got != codes.Internal {
			t.Errorf("undecodable body over grpc = %v, want %v", got, codes.Internal)
		}
	})
}

type httpRefusal struct {
	Status  int
	Code    codes.Code
	Message string
}

func dialGRPCOf(t *testing.T, served servedIngest) grpcClient {
	t.Helper()
	client, isGRPC := served.grpcPort.dial(t).(grpcClient)
	if !isGRPC {
		t.Fatal("the grpc port was dialled by another client")
	}
	return client
}

func TestIsAbortMatchesOnlyTheAbortHandlerError(t *testing.T) {
	tests := []struct {
		name      string
		recovered any
		want      bool
	}{
		{
			name:      "the abort error",
			recovered: http.ErrAbortHandler,
			want:      true,
		},
		{
			name:      "a wrapped abort error",
			recovered: fmt.Errorf("respond: %w", http.ErrAbortHandler),
			want:      true,
		},
		{
			name:      "another error",
			recovered: io.EOF,
		},
		{
			name:      "the abort text as a string",
			recovered: http.ErrAbortHandler.Error(),
		},
		{
			name: "nil",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isAbort(tt.recovered); got != tt.want {
				t.Errorf("isAbort(%v) = %t, want %t", tt.recovered, got, tt.want)
			}
		})
	}
}

const (
	partialReason = "span rejected by the test acceptor"
	journalDetail = "journal node 10.0.0.7:4222"
)

type portAnswer struct {
	Code          codes.Code
	Message       string
	RejectedSpans int64
	ErrorMessage  string
	Received      [][]byte
}

type receivedRequests struct {
	wires [][]byte
}

func (r *receivedRequests) recording(t *testing.T, receiver acceptFunc) acceptFunc {
	return func(ctx context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
		wire, err := request.MarshalProto()
		if err != nil {
			t.Errorf("encode the received request: %v", err)
		}
		r.wires = append(r.wires, wire)
		return receiver(ctx, request)
	}
}

func TestHTTPRefusesABombHiddenInAGroupBeforeDecoding(t *testing.T) {
	bomb := otlptest.HiddenInGroup(otlptest.SpanBomb(1 << 20))
	received := &receivedRequests{}
	fixture := newRunFixture(t, received.recording(t, rejectingAllButOne))
	recorder := httptest.NewRecorder()
	request := tracesRequestOf(t, validExport(), bytes.NewReader(bomb))
	before := heaptest.Allocated()
	unguarded(handlerOf(fixture)).ServeHTTP(recorder, request)
	allocated := heaptest.Allocated() - before
	if recorder.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	wantEvents := []map[string]any{
		{
			"reason": "malformed",
		},
	}
	gotEvents := logtest.Picked(fixture.logs.All(t, "otlp.export.decode_rejected"), "reason")
	if diff := cmp.Diff(wantEvents, gotEvents); diff != "" {
		t.Errorf("decode_rejected events (-want +got):\n%s", diff)
	}
	if len(received.wires) != 0 {
		t.Errorf("acceptor received %d requests, want none", len(received.wires))
	}
	if allocated > MaxDecodedBytes {
		t.Errorf("a refused request allocated %d bytes, want at most the %d-byte limit", allocated, MaxDecodedBytes)
	}
}

func rejectingAllButOne(_ context.Context, request ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
	rejected := max(request.Traces().SpanCount()-1, 0)
	return ingest.AcceptResult{
		Accepted: request.Traces().SpanCount() - rejected,
		Rejected: rejected,
		Reasons:  slices.Repeat([]string{partialReason}, min(rejected, 1)),
	}, nil
}

func failingAppend(cause error) acceptFunc {
	return func(context.Context, ptraceotlp.ExportRequest) (ingest.AcceptResult, error) {
		return ingest.AcceptResult{}, fmt.Errorf("append to %s: %w", journalDetail, cause)
	}
}

func grpcAnswerOf(t *testing.T, receiver acceptFunc, wire []byte) portAnswer {
	t.Helper()
	received := &receivedRequests{}
	fixture := newRunFixture(t, received.recording(t, receiver))
	codec := decodeCodec(fixture.export.events)
	response, err := fixture.handle(t, func(target any) error {
		return codec.Unmarshal(mem.BufferSlice{mem.SliceBuffer(wire)}, target)
	})
	answer := status.Convert(err)
	exported, isResponse := response.(ptraceotlp.ExportResponse)
	if !isResponse {
		exported = ptraceotlp.NewExportResponse()
	}
	return portAnswer{
		Code:          answer.Code(),
		Message:       answer.Message(),
		RejectedSpans: exported.PartialSuccess().RejectedSpans(),
		ErrorMessage:  exported.PartialSuccess().ErrorMessage(),
		Received:      received.wires,
	}
}

func httpAnswerOf(t *testing.T, receiver acceptFunc, wire []byte) portAnswer {
	t.Helper()
	received := &receivedRequests{}
	fixture := newRunFixture(t, received.recording(t, receiver))
	recorder := httptest.NewRecorder()
	unguarded(handlerOf(fixture)).ServeHTTP(recorder, tracesRequestOf(t, validExport(), bytes.NewReader(wire)))
	answer := grpcStatusOf(t, recorder)
	exported := ptraceotlp.NewExportResponse()
	if answer.Code() == codes.OK {
		if err := exported.UnmarshalProto(recorder.Body.Bytes()); err != nil {
			t.Fatalf("decode the export response: %v", err)
		}
	}
	return portAnswer{
		Code:          answer.Code(),
		Message:       answer.Message(),
		RejectedSpans: exported.PartialSuccess().RejectedSpans(),
		ErrorMessage:  exported.PartialSuccess().ErrorMessage(),
		Received:      received.wires,
	}
}

func grpcStatusOf(t *testing.T, recorder *httptest.ResponseRecorder) *status.Status {
	t.Helper()
	if recorder.Code == http.StatusOK {
		return status.New(codes.OK, "")
	}
	decoded := &statuspb.Status{}
	if err := proto.Unmarshal(recorder.Body.Bytes(), decoded); err != nil {
		t.Fatalf("decode the refusal body: %v", err)
	}
	return status.FromProto(decoded)
}

func spansOf(t *testing.T, count int) []byte {
	t.Helper()
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	for index := range count {
		otlptest.AppendNumberedSpan(spans, index)
	}
	return otlptest.Encode(t, traces)
}

type portAnswers struct {
	GRPC portAnswer
	HTTP portAnswer
}

func TestHTTPMatchesGRPCForTheSameRequest(t *testing.T) {
	tests := []struct {
		name     string
		spans    int
		receiver acceptFunc
		want     portAnswer
	}{
		{
			name:     "an empty request",
			receiver: rejectingAllButOne,
		},
		{
			name:     "a partially accepted request",
			spans:    3,
			receiver: rejectingAllButOne,
			want: portAnswer{
				RejectedSpans: 2,
				ErrorMessage:  partialReason,
			},
		},
		{
			name:     "a whole request",
			spans:    1,
			receiver: rejectingAllButOne,
		},
		{
			name:     "a poisoned batch",
			spans:    1,
			receiver: batchPanicking,
			want: portAnswer{
				Code:    codes.InvalidArgument,
				Message: batchPanickedText,
			},
		},
		{
			name:     "a canceled append",
			spans:    1,
			receiver: failingAppend(context.Canceled),
			want: portAnswer{
				Code:    codes.Canceled,
				Message: "request canceled",
			},
		},
		{
			name:     "an append past its deadline",
			spans:    1,
			receiver: failingAppend(context.DeadlineExceeded),
			want: portAnswer{
				Code:    codes.DeadlineExceeded,
				Message: "request deadline exceeded",
			},
		},
		{
			name:     "an append that failed with the status of another service",
			spans:    1,
			receiver: failingAppend(status.Error(codes.NotFound, journalDetail)),
			want: portAnswer{
				Code:    codes.Internal,
				Message: "internal error",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wire := spansOf(t, tt.spans)
			tt.want.Received = [][]byte{wire}
			got := portAnswers{
				GRPC: grpcAnswerOf(t, tt.receiver, wire),
				HTTP: httpAnswerOf(t, tt.receiver, wire),
			}
			want := portAnswers{
				GRPC: tt.want,
				HTTP: tt.want,
			}
			if diff := cmp.Diff(want, got, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("the same bytes on both ports (-want +got):\n%s", diff)
			}
		})
	}
}
