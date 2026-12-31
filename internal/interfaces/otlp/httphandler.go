package otlp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/DmytroLysenko1/faultline/internal/application/ingestauth"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

type routePath string

const (
	pastDeadlineSeconds           = 1
	tracesPath          routePath = "/v1/traces"
)

func (p routePath) String() string {
	return string(p)
}

var errResponseStalled = errors.New("response was not taken in time")

type httpHandler struct {
	export   guardedExport
	events   *httpEvents
	inFlight *handlersInFlight
	gzip     gzipReaders
	codec    *decodelimit.Codec
}

func (h *httpHandler) serve(ctx context.Context, x httpExchange) {
	if !h.inFlight.enter() {
		x.refuse(ctx, statusFailure(stoppingStatus()))
		return
	}
	defer h.inFlight.leave()
	h.answer(ctx, x)
}

func (h *httpHandler) answer(ctx context.Context, x httpExchange) {
	held, negotiated, err := h.screen(ctx, x.request)
	body := h.body(ctx, x, negotiated)
	if err != nil {
		h.fail(ctx, x, held.principal, err, body)
		return
	}
	visit := h.export.connections.Authenticated(remoteOf(ctx), held.principal.TokenID)
	defer visit.Served()
	result, err := h.export.run(ctx, held, body.export())
	if err != nil {
		h.fail(ctx, x, held.principal, err, body)
		return
	}
	h.export.events.accepted(ctx, result)
	x.respondWith(ctx, http.StatusOK, nil, responseOf(result).MarshalProto)
}

func (h *httpHandler) screen(ctx context.Context, request *http.Request) (verdict, negotiatedBody, error) {
	if err := routeOf(request); err != nil {
		return verdict{}, negotiatedBody{}, err
	}
	held := h.export.gate.check(ctx, request.Header.Values(authorizationHeader))
	request.Header.Del(authorizationHeader)
	if held.refusal != nil {
		return held, negotiatedBody{}, answeredError{
			error: h.export.gate.refuse(ctx, held.refusal),
		}
	}
	negotiated, err := negotiate(request.Header, request.ContentLength)
	return held, negotiated, err
}

func routeOf(request *http.Request) error {
	if request.URL.Path != tracesPath.String() {
		return errPathNotFound
	}
	if request.Method != http.MethodPost {
		return errMethodNotAllowed
	}
	return nil
}

func (h *httpHandler) body(ctx context.Context, x httpExchange, negotiated negotiatedBody) *httpBody {
	controller := http.NewResponseController(x.writer)
	return &httpBody{
		transport: &transportReader{
			reader: http.MaxBytesReader(nil, x.request.Body, MaxRecvMsgBytes),
		},
		negotiated: negotiated,
		gzip:       &h.gzip,
		request:    x.request,
		codec:      h.codec,
		holdLimit:  h.export.holdLimit,
		abort: func() {
			x.stopReading(ctx, controller)
		},
	}
}

func (h *httpHandler) fail(ctx context.Context, x httpExchange, principal ingestauth.Principal, err error, body *httpBody) {
	if errors.Is(err, errPanic) {
		panic(http.ErrAbortHandler)
	}
	failure, matched := httpFailureOf(err)
	if !matched {
		failure = statusFailure(status.Convert(h.export.fail(ctx, principal, err)))
	}
	failure.report(h.events, ctx, principal.TokenID, err)
	x.respondRefused(ctx, failure, body.discard)
}

func pastDeadline() time.Time {
	return time.Unix(pastDeadlineSeconds, 0)
}

type httpExchange struct {
	writer  http.ResponseWriter
	request *http.Request
	body    *trackedBody
	events  *events
}

func newHTTPExchange(ctx context.Context, writer http.ResponseWriter, request *http.Request, shared *events) httpExchange {
	request.Trailer = nil
	body := &trackedBody{
		ReadCloser: request.Body,
		request:    request,
		atEOF:      request.Body == http.NoBody,
	}
	tracked := request.WithContext(ctx)
	tracked.Body = body
	return httpExchange{
		writer:  writer,
		request: tracked,
		body:    body,
		events:  shared,
	}
}

func (x httpExchange) respondRefused(ctx context.Context, failure httpFailure, discard func() error) {
	if failure.drainsBody {
		x.discardBody(ctx, discard)
	}
	x.refuse(ctx, failure)
}

func (x httpExchange) refuse(ctx context.Context, failure httpFailure) {
	x.respondWith(ctx, failure.code, failure.header, func() ([]byte, error) {
		return proto.Marshal(failure.status.Proto())
	})
}

func (x httpExchange) respondWith(ctx context.Context, code int, header http.Header, encode func() ([]byte, error)) {
	body, err := encode()
	if err != nil {
		x.events.internal(ctx, fmt.Errorf("encode the response: %w", err))
		panic(http.ErrAbortHandler)
	}
	x.respond(ctx, code, header, body)
}

func (x httpExchange) discardBody(ctx context.Context, discard func() error) {
	if err := discard(); err != nil {
		x.events.interrupted(ctx, err)
	}
}

func (x httpExchange) respond(ctx context.Context, code int, header http.Header, body []byte) {
	maps.Copy(x.writer.Header(), header)
	x.writer.Header().Set(contentTypeHeader.String(), protobufMediaType.String())
	x.writer.Header().Set(contentLengthHeader.String(), strconv.Itoa(len(body)))
	if x.closesAfterAnswer(ctx) {
		x.writer.Header().Set(connectionHeader.String(), closeConnection)
	}
	controller := http.NewResponseController(x.writer)
	x.resumeWriting(ctx, controller)
	cut := func() {
		x.stopWriting(ctx, controller)
	}
	fired, err := watched(ConnectionTimeout, cut, func() error {
		return x.send(controller, code, body)
	})
	if fired {
		err = errors.Join(errResponseStalled, err)
	}
	if err != nil {
		x.events.interrupted(ctx, err)
		panic(http.ErrAbortHandler)
	}
}

func (x httpExchange) send(controller *http.ResponseController, code int, body []byte) error {
	x.writer.WriteHeader(code)
	if _, err := x.writer.Write(body); err != nil {
		return fmt.Errorf("write the response: %w", err)
	}
	if err := controller.Flush(); err != nil {
		return fmt.Errorf("flush the response: %w", err)
	}
	return nil
}

func (x httpExchange) resumeReading(ctx context.Context, controller *http.ResponseController) {
	if err := controller.SetReadDeadline(time.Time{}); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("resume reading: %w", err))
	}
}

func (x httpExchange) resumeWriting(ctx context.Context, controller *http.ResponseController) {
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("resume writing: %w", err))
	}
}

func (x httpExchange) stopWriting(ctx context.Context, controller *http.ResponseController) {
	if err := controller.SetWriteDeadline(pastDeadline()); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("stop writing: %w", err))
	}
}

func (x httpExchange) stopReading(ctx context.Context, controller *http.ResponseController) {
	if budget, found := budgetOf(ctx); found {
		budget.cut.Store(true)
	}
	if err := controller.SetReadDeadline(pastDeadline()); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("stop reading: %w", err))
	}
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

func (x httpExchange) countPanic(ctx context.Context, recovered any) {
	if isAbort(recovered) {
		return
	}
	x.events.handlerPanicked(ctx, recovered)
}

func isAbort(recovered any) bool {
	err, isError := recovered.(error)
	return isError && errors.Is(err, http.ErrAbortHandler)
}
