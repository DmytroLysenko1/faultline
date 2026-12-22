package otlp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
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

func pastDeadline() time.Time {
	return time.Unix(pastDeadlineSeconds, 0)
}

type httpExchange struct {
	writer  http.ResponseWriter
	request *http.Request
	events  *events
}

func (x httpExchange) respondRefused(ctx context.Context, failure httpFailure, discard func() error) {
	if failure.code == http.StatusTooManyRequests {
		x.discardBody(ctx, discard)
	}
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
	controller := http.NewResponseController(x.writer)
	dog := armWatchdog(ConnectionTimeout, func() {
		x.stopWriting(ctx, controller)
	})
	x.writer.WriteHeader(code)
	err := x.send(controller, body)
	if dog.stop() {
		err = errors.Join(errResponseStalled, err)
	}
	if err != nil {
		x.events.interrupted(ctx, err)
		panic(http.ErrAbortHandler)
	}
}

func (x httpExchange) send(controller *http.ResponseController, body []byte) error {
	if _, err := x.writer.Write(body); err != nil {
		return fmt.Errorf("write the response: %w", err)
	}
	if err := controller.Flush(); err != nil {
		return fmt.Errorf("flush the response: %w", err)
	}
	return nil
}

func (x httpExchange) stopWriting(ctx context.Context, controller *http.ResponseController) {
	if err := controller.SetWriteDeadline(pastDeadline()); err != nil {
		x.events.interrupted(ctx, fmt.Errorf("stop writing: %w", err))
	}
}
