package otlp

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
)

const pastDeadlineSeconds = 1

var errResponseStalled = errors.New("response was not taken in time")

func pastDeadline() time.Time {
	return time.Unix(pastDeadlineSeconds, 0)
}

type httpExchange struct {
	writer  http.ResponseWriter
	request *http.Request
	events  *events
}

func (x httpExchange) respondRefused(failure httpFailure, discard func() error) {
	if failure.code == http.StatusTooManyRequests {
		x.discardBody(discard)
	}
	body, err := proto.Marshal(failure.status.Proto())
	if err != nil {
		x.events.internal(x.request.Context(), fmt.Errorf("marshal the refusal: %w", err))
		panic(http.ErrAbortHandler)
	}
	x.respond(failure.code, failure.header, body)
}

func (x httpExchange) discardBody(discard func() error) {
	if err := discard(); err != nil {
		x.events.interrupted(x.request.Context(), err)
	}
}

func (x httpExchange) respond(code int, header http.Header, body []byte) {
	maps.Copy(x.writer.Header(), header)
	x.writer.Header().Set(contentTypeHeader.String(), protobufMediaType.String())
	x.writer.Header().Set(contentLengthHeader.String(), strconv.Itoa(len(body)))
	controller := http.NewResponseController(x.writer)
	dog := armWatchdog(ConnectionTimeout, func() {
		x.stopWriting(controller)
	})
	x.writer.WriteHeader(code)
	err := x.send(controller, body)
	if dog.stop() {
		err = errors.Join(errResponseStalled, err)
	}
	if err != nil {
		x.events.interrupted(x.request.Context(), err)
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

func (x httpExchange) stopWriting(controller *http.ResponseController) {
	if err := controller.SetWriteDeadline(pastDeadline()); err != nil {
		x.events.interrupted(x.request.Context(), fmt.Errorf("stop writing: %w", err))
	}
}
