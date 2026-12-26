package profiling

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"time"
)

const (
	mebibyte = 1 << 20

	maxTraceBytes   = 48 * mebibyte
	traceTailBytes  = 16 * mebibyte
	traceLimitBytes = maxTraceBytes - traceTailBytes

	traceCutHeader = "X-Trace-Cut"
	traceLostBody  = "the trace was cut because events came too fast, ask for fewer seconds"
)

type timeSource interface {
	Now() time.Time
}

type tracer struct {
	clock  timeSource
	record http.HandlerFunc
}

func (t *tracer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	recorded := t.recordBounded(request)
	deadline := t.clock.Now().Add(writeTimeout)
	if err := http.NewResponseController(writer).SetWriteDeadline(deadline); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	recorded.sendTo(writer)
}

func (t *tracer) recordBounded(request *http.Request) *recording {
	ctx, end := context.WithCancel(request.Context())
	defer end()
	recorded := &recording{
		header: http.Header{},
		status: http.StatusOK,
		data:   make([]byte, 0, maxTraceBytes),
		end:    end,
	}
	t.record(recorded, request.WithContext(ctx))
	return recorded
}

type recording struct {
	header http.Header
	status int
	data   []byte
	lost   bool
	end    context.CancelFunc
}

func (r *recording) Header() http.Header {
	return r.header
}

func (r *recording) WriteHeader(status int) {
	r.status = status
}

func (r *recording) Write(data []byte) (int, error) {
	kept := min(len(data), cap(r.data)-len(r.data))
	r.data = append(r.data, data[:kept]...)
	r.lost = r.lost || kept < len(data)
	if r.cut() {
		r.end()
	}
	return len(data), nil
}

func (r *recording) cut() bool {
	return len(r.data) >= traceLimitBytes
}

func (r *recording) sendTo(writer http.ResponseWriter) {
	if r.lost {
		http.Error(writer, traceLostBody, http.StatusInternalServerError)
		return
	}
	maps.Copy(writer.Header(), r.header)
	writer.Header().Set("Content-Length", strconv.Itoa(len(r.data)))
	if r.cut() {
		writer.Header().Set(traceCutHeader, fmt.Sprintf("ended at %d MiB, before the time asked for", traceLimitBytes/mebibyte))
	}
	writer.WriteHeader(r.status)
	if _, err := writer.Write(r.data); err != nil {
		return
	}
}
