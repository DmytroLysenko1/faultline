package profiling

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	traceRequest  = "GET /debug/pprof/trace HTTP/1.1\r\nHost: pprof\r\n\r\n"
	chunkBytes    = 1 << 20
	endlessChunks = 100
	aMinute       = time.Minute
)

type deadlineRecorder struct {
	*httptest.ResponseRecorder
}

func (d *deadlineRecorder) SetWriteDeadline(time.Time) error {
	return nil
}

func newDeadlineRecorder() *deadlineRecorder {
	return &deadlineRecorder{
		ResponseRecorder: httptest.NewRecorder(),
	}
}

func writeChunks(writer io.Writer, count int) {
	for range count {
		_, _ = writer.Write(make([]byte, chunkBytes))
	}
}

func recordsUntilEnded(writer http.ResponseWriter, request *http.Request) {
	for range endlessChunks {
		if request.Context().Err() != nil {
			break
		}
		writeChunks(writer, 1)
	}
	writeChunks(writer, 1)
}

func recordsChunks(count int) http.HandlerFunc {
	return func(writer http.ResponseWriter, _ *http.Request) {
		writeChunks(writer, count)
	}
}

type traceAnswer struct {
	Status int
	Length string
	Cut    string
	Body   int
}

func TestATraceEndsAtItsByteLimitAndSaysSo(t *testing.T) {
	tests := []struct {
		name string
		args http.HandlerFunc
		want traceAnswer
	}{
		{
			name: "events without an end",
			args: recordsUntilEnded,
			want: traceAnswer{
				Status: http.StatusOK,
				Length: "34603008",
				Cut:    "ended at 32 MiB, before the time asked for",
				Body:   34603008,
			},
		},
		{
			name: "one part below the limit",
			args: recordsChunks(31),
			want: traceAnswer{
				Status: http.StatusOK,
				Length: "32505856",
				Body:   32505856,
			},
		},
		{
			name: "the last events fill the room exactly",
			args: recordsChunks(48),
			want: traceAnswer{
				Status: http.StatusOK,
				Length: "50331648",
				Cut:    "ended at 32 MiB, before the time asked for",
				Body:   50331648,
			},
		},
		{
			name: "the last events do not fit",
			args: recordsChunks(49),
			want: traceAnswer{
				Status: http.StatusInternalServerError,
				Body:   len("the trace was cut because events came too fast, ask for fewer seconds\n"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := newDeadlineRecorder()
			traces := &tracer{
				clock:  clock.System{},
				record: tt.args,
			}

			traces.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

			difftest.Assert(t, "answer", tt.want, traceAnswer{
				Status: recorder.Code,
				Length: recorder.Header().Get("Content-Length"),
				Cut:    recorder.Header().Get("X-Trace-Cut"),
				Body:   recorder.Body.Len(),
			})
		})
	}
}

func TestARecordingNeverHoldsMoreThanItsRoom(t *testing.T) {
	traces := &tracer{
		record: recordsChunks(100),
	}

	recorded := traces.recordBounded(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

	difftest.Assert(t, "bytes held and room", []int{50331648, 50331648}, []int{len(recorded.data), cap(recorded.data)})
}

func TestATraceThatCannotStartAnswersWithItsReason(t *testing.T) {
	recorder := newDeadlineRecorder()
	traces := &tracer{
		clock: clock.System{},
		record: func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "tracing is on", http.StatusInternalServerError)
		},
	}

	traces.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

	difftest.Assert(t, "status", http.StatusInternalServerError, recorder.Code)
	difftest.Assert(t, "reason", "tracing is on\n", recorder.Body.String())
}

func TestATraceWithoutAWriteLimitIsNotSent(t *testing.T) {
	recorder := httptest.NewRecorder()
	traces := &tracer{
		clock:  clock.System{},
		record: recordsChunks(1),
	}

	traces.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

	difftest.Assert(t, "status", http.StatusInternalServerError, recorder.Code)
	difftest.Assert(t, "reason", "feature not supported\n", recorder.Body.String())
}

func TestAServedTraceIsRecordedBeforeItIsSent(t *testing.T) {
	recorder := newDeadlineRecorder()

	newHandler(clock.System{}).ServeHTTP(recorder,
		httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/debug/pprof/trace?seconds=0.001", http.NoBody))

	difftest.Assert(t, "status", http.StatusOK, recorder.Code)
	difftest.Assert(t, "type", "application/octet-stream", recorder.Header().Get("Content-Type"))
	if recorder.Header().Get("Content-Length") == "" {
		t.Error("the trace was sent while it was recorded: its length is not known")
	}
}

func connectTo(t *testing.T, handler http.Handler) net.Conn {
	t.Helper()
	listener := porttest.NewPipeListener()
	server := newServer(t.Context(), handler, slog.New(slog.DiscardHandler))
	served := make(chan error, 1)
	go func() {
		served <- server.Serve(listener)
	}()
	conn, err := listener.Connect(t.Context())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		if err := errors.Join(conn.Close(), server.Close()); err != nil {
			t.Errorf("close: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve = %v, want %v", err, http.ErrServerClosed)
		}
	})
	if _, err := io.WriteString(conn, traceRequest); err != nil {
		t.Fatalf("send the request: %v", err)
	}
	return conn
}

func TestAClientBehindLosesTheSlotAfterTheWriteTimeout(t *testing.T) {
	tests := []struct {
		name string
		args int64
	}{
		{
			name: "never reads",
			args: 0,
		},
		{
			name: "reads slowly",
			args: 1 << 10,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				recorded := make(chan struct{})
				handler := newHandler(clock.System{})
				handler.next = &tracer{
					clock: clock.System{},
					record: func(writer http.ResponseWriter, request *http.Request) {
						recordsUntilEnded(writer, request)
						close(recorded)
					},
				}
				conn := connectTo(t, handler)
				everySecond := time.NewTicker(time.Second)
				defer everySecond.Stop()
				go func() {
					for {
						select {
						case <-everySecond.C:
							_, _ = io.CopyN(io.Discard, conn, tt.args)
						case <-t.Context().Done():
							return
						}
					}
				}()
				<-recorded
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), aMinute)
				defer cancel()

				err := handler.close(ctx)

				difftest.Assert(t, "wait for the slot", nil, err)
				difftest.Assert(t, "time until the slot is free", 10*time.Second, time.Since(start))
			})
		})
	}
}

func TestATraceLongerThanTheWriteTimeoutArrivesWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := connectTo(t, &tracer{
			clock: clock.System{},
			record: func(writer http.ResponseWriter, request *http.Request) {
				recording, cancel := context.WithTimeout(request.Context(), aMinute)
				defer cancel()
				<-recording.Done()
				writeChunks(writer, 1)
			},
		})

		response, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("read the answer: %v", err)
		}
		defer func() { _ = response.Body.Close() }()
		read, err := io.Copy(io.Discard, response.Body)

		difftest.Assert(t, "error", nil, err)
		difftest.Assert(t, "bytes", int64(1048576), read)
	})
}
