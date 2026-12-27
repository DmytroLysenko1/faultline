package otlp

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/mem"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	tracesURL            = "http://otlp/v1/traces"
	gzipBombBytes        = 1 << 30
	gzipBombChunkBytes   = 1 << 20
	gzipBombReadLimit    = 64 << 10
	chunkedOverLimit     = 5 << 20
	emptyMembersOverflow = MaxRecvMsgBytes/20 + 1
	gzipTrailerBytes     = 8
	smuggledLength       = "4"
	garbageAfterStream   = "garbage after the stream"
	statusAccepted       = http.StatusOK
	tooLargeText         = "request body exceeds the size limit"
	badGzipText          = "request body is not a valid gzip stream"
	interruptedText      = "request body was interrupted"
	undecodableText      = "request body is not a valid export request"
	discardedBodyBytes   = 1 << 20
	spansOverOneChunk    = 2_000

	fieldResourceSpans   = 1
	fieldSchemaURL       = 3
	boundaryFramingBytes = 10
	schemaURLFiller      = 'a'
	heldHTTPRequests     = RequestSlots
)

type countingReader struct {
	reader io.Reader
	read   atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.reader.Read(p)
	c.read.Add(int64(n))
	return n, err
}

type bodyOutcome struct {
	Status  int
	Message string
	Spans   int
}

type bodyReadCase struct {
	encoding contentEncoding
	length   int64
	body     io.Reader
}

func testOptions() Options {
	return DefaultOptions(logtest.Logger(&logtest.Buffer{}), clocktest.NewManual(time.Unix(0, 0)))
}

type bodySource struct {
	writer   http.ResponseWriter
	request  *http.Request
	encoding contentEncoding
	events   *events
	buffers  mem.BufferPool
	abort    func()
}

func bodyOf(source bodySource) *httpBody {
	codec := decodeCodec(source.events)
	codec.Buffers = source.buffers
	handler := &httpHandler{
		export: guardedExport{
			holdLimit: SlotHoldLimit,
		},
		codec: codec,
	}
	ctx := source.request.Context()
	exchange := newHTTPExchange(ctx, source.writer, source.request, source.events)
	body := handler.body(ctx, exchange, negotiatedBody{
		Encoding: source.encoding,
	})
	body.abort = source.abort
	return body
}

func readOutcome(t *testing.T, args bodyReadCase) bodyOutcome {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, args.body)
	request.ContentLength = args.length
	return readRequestOutcome(t, request, args.encoding)
}

func readStrictly(t *testing.T, request *http.Request, encoding contentEncoding) (ptraceotlp.ExportRequest, error) {
	t.Helper()
	buffers := otlptest.NewStrictBuffers(t)
	body := bodyOf(bodySource{
		writer:   httptest.NewRecorder(),
		request:  request,
		encoding: encoding,
		events:   newEvents(testOptions()),
		buffers:  buffers,
		abort:    func() {},
	})
	exported, err := body.read()
	buffers.AssertAllReturned()
	return exported, err
}

func readRequestOutcome(t *testing.T, request *http.Request, encoding contentEncoding) bodyOutcome {
	t.Helper()
	exported, err := readStrictly(t, request, encoding)
	if err == nil {
		return bodyOutcome{
			Status: statusAccepted,
			Spans:  exported.Traces().SpanCount(),
		}
	}
	failure, matched := httpFailureOf(err)
	if !matched {
		t.Fatalf("read error %v has no HTTP rule", err)
	}
	return bodyOutcome{
		Status:  failure.code,
		Message: failure.status.Message(),
	}
}

func oneSpan() ptrace.Traces {
	return otlptest.NumberedSpans(1)
}

func encodedSpans(t *testing.T) []byte {
	t.Helper()
	return otlptest.Encode(t, oneSpan())
}

func chunked(t *testing.T, body []byte) []byte {
	t.Helper()
	var stream bytes.Buffer
	writer := httputil.NewChunkedWriter(&stream)
	if _, err := writer.Write(body); err != nil {
		t.Fatalf("chunk the body: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the chunked body: %v", err)
	}
	stream.WriteString("\r\n")
	return stream.Bytes()
}

func gzipBomb(t *testing.T) *countingReader {
	t.Helper()
	reader, writer := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		writer.CloseWithError(writeZeros(writer))
	}()
	t.Cleanup(func() {
		reader.CloseWithError(io.ErrClosedPipe)
		<-done
	})
	return &countingReader{
		reader: reader,
	}
}

func writeZeros(destination io.Writer) error {
	compressor := gzip.NewWriter(destination)
	zeros := make([]byte, gzipBombChunkBytes)
	for range gzipBombBytes / gzipBombChunkBytes {
		if _, err := compressor.Write(zeros); err != nil {
			return err
		}
	}
	return compressor.Close()
}

func TestHTTPChunkedBodyOverLimitIs413(t *testing.T) {
	overLimit := bytes.Repeat([]byte{1}, chunkedOverLimit)
	t.Run("chunked identity body of 5 MiB", func(t *testing.T) {
		got := readOutcome(t, bodyReadCase{
			encoding: identityEncoding,
			length:   -1,
			body:     bytes.NewReader(overLimit),
		})
		want := bodyOutcome{
			Status:  http.StatusRequestEntityTooLarge,
			Message: tooLargeText,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("outcome mismatch (-want +got):\n%s", diff)
		}
	})
	t.Run("gzip of empty members over 4 MiB compressed", func(t *testing.T) {
		got := readOutcome(t, bodyReadCase{
			encoding: gzipEncoding,
			length:   -1,
			body:     bytes.NewReader(bytes.Repeat(otlptest.Gzip(t, nil), emptyMembersOverflow)),
		})
		want := bodyOutcome{
			Status:  http.StatusRequestEntityTooLarge,
			Message: tooLargeText,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("outcome mismatch (-want +got):\n%s", diff)
		}
	})
	t.Run("Content-Length beside chunked Transfer-Encoding", func(t *testing.T) {
		raw := "POST /v1/traces HTTP/1.1\r\nHost: otlp\r\nContent-Length: " + smuggledLength +
			"\r\nTransfer-Encoding: chunked\r\n\r\n" + string(chunked(t, overLimit))
		request, err := http.ReadRequest(bufio.NewReader(strings.NewReader(raw)))
		if err != nil {
			t.Fatalf("parse the smuggling request: %v", err)
		}
		got := readRequestOutcome(t, request.WithContext(t.Context()), identityEncoding)
		want := bodyOutcome{
			Status:  http.StatusRequestEntityTooLarge,
			Message: tooLargeText,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("outcome mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestHTTPGzipBombIsTooLarge(t *testing.T) {
	t.Run("1 GiB of zeros is refused after at most 64 KiB compressed", func(t *testing.T) {
		bomb := gzipBomb(t)
		got := readOutcome(t, bodyReadCase{
			encoding: gzipEncoding,
			length:   -1,
			body:     bomb,
		})
		want := bodyOutcome{
			Status:  http.StatusRequestEntityTooLarge,
			Message: tooLargeText,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("outcome mismatch (-want +got):\n%s", diff)
		}
		if read := bomb.read.Load(); read > gzipBombReadLimit {
			t.Errorf("read %d compressed bytes, want at most %d", read, gzipBombReadLimit)
		}
	})
	t.Run("one byte over 4 MiB decompressed", func(t *testing.T) {
		got := readOutcome(t, bodyReadCase{
			encoding: gzipEncoding,
			length:   -1,
			body:     bytes.NewReader(otlptest.Gzip(t, make([]byte, MaxRecvMsgBytes+1))),
		})
		want := bodyOutcome{
			Status:  http.StatusRequestEntityTooLarge,
			Message: tooLargeText,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("outcome mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestATooLargeHTTPBodyIsReadOneByteOverTheLimit(t *testing.T) {
	source := &countingReader{
		reader: bytes.NewReader(make([]byte, 3*MaxRecvMsgBytes)),
	}
	buffers := otlptest.NewStrictBuffers(t)
	body := &httpBody{
		codec: &decodelimit.Codec{
			Buffers: buffers,
		},
	}

	chunks, err := body.limited(source)
	chunks.Free()

	buffers.AssertAllReturned()
	if !errors.Is(err, errBodyTooLarge) {
		t.Fatalf("err = %v, want %v", err, errBodyTooLarge)
	}
	if diff := cmp.Diff("decoded body over 4194304 bytes: "+tooLargeText, err.Error()); diff != "" {
		t.Errorf("another refusal (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(int64(4_194_305), source.read.Load()); diff != "" {
		t.Errorf("bytes read of a body of 12 MiB (-want +got):\n%s", diff)
	}
}

func requestOfExactlyTheLimit(t *testing.T) []byte {
	t.Helper()
	schemaURL := bytes.Repeat([]byte{schemaURLFiller}, MaxRecvMsgBytes-boundaryFramingBytes)
	wire := otlptest.Message(fieldResourceSpans, otlptest.Message(fieldSchemaURL, schemaURL))
	if len(wire) != MaxRecvMsgBytes {
		t.Fatalf("the boundary request has %d bytes, want %d", len(wire), MaxRecvMsgBytes)
	}
	return wire
}

func TestHTTPBodyOfExactlyTheLimitIsAccepted(t *testing.T) {
	wire := requestOfExactlyTheLimit(t)
	tests := []struct {
		name string
		args bodyReadCase
	}{
		{
			name: "identity body of exactly 4 MiB",
			args: bodyReadCase{
				encoding: identityEncoding,
				length:   MaxRecvMsgBytes,
				body:     bytes.NewReader(wire),
			},
		},
		{
			name: "gzip body of exactly 4 MiB decompressed",
			args: bodyReadCase{
				encoding: gzipEncoding,
				length:   -1,
				body:     bytes.NewReader(otlptest.Gzip(t, wire)),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := bodyOutcome{
				Status: statusAccepted,
			}
			if diff := cmp.Diff(want, readOutcome(t, tt.args)); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPGzipStreamsAreChecked(t *testing.T) {
	wire := encodedSpans(t)
	stream := otlptest.Gzip(t, wire)
	badChecksum := bytes.Clone(stream)
	badChecksum[len(badChecksum)-otlptest.GzipChecksumFromEnd] ^= 0xff
	half := len(wire) / 2
	tests := []struct {
		name string
		args []byte
		want bodyOutcome
	}{
		{
			name: "garbage after the stream",
			args: append(bytes.Clone(stream), garbageAfterStream...),
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: badGzipText,
			},
		},
		{
			name: "bad checksum",
			args: badChecksum,
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: badGzipText,
			},
		},
		{
			name: "not gzip at all",
			args: wire,
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: badGzipText,
			},
		},
		{
			name: "truncated trailer",
			args: stream[:len(stream)-gzipTrailerBytes],
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: badGzipText,
			},
		},
		{
			name: "reserved header flag",
			args: withHeader(stream, otlptest.GzipReservedFlag),
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: badGzipText,
			},
		},
		{
			name: "two members make one request",
			args: otlptest.Gzip(t, wire[:half], wire[half:]),
			want: bodyOutcome{
				Status: statusAccepted,
				Spans:  1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := readOutcome(t, bodyReadCase{
				encoding: gzipEncoding,
				length:   int64(len(tt.args)),
				body:     bytes.NewReader(tt.args),
			})
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnHTTPRequestKeepsNothingOfItsReturnedBuffers(t *testing.T) {
	wire := encodedSpans(t)
	long := spansOf(t, spansOverOneChunk)
	tests := []struct {
		name     string
		encoding contentEncoding
		args     []byte
		want     []byte
	}{
		{
			name:     "identity body",
			encoding: identityEncoding,
			args:     wire,
			want:     wire,
		},
		{
			name:     "gzip body",
			encoding: gzipEncoding,
			args:     otlptest.Gzip(t, wire),
			want:     wire,
		},
		{
			name:     "gzip body of several buffers",
			encoding: gzipEncoding,
			args:     otlptest.Gzip(t, long),
			want:     long,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tracesURL, bytes.NewReader(tt.args))
			exported, err := readStrictly(t, request, tt.encoding)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(tt.want, otlptest.Encode(t, exported.Traces())) {
				t.Error("the request changed when its buffers were overwritten")
			}
		})
	}
}

func TestAnHTTPBodyGivesItsGzipReaderBack(t *testing.T) {
	stream := otlptest.Gzip(t, encodedSpans(t))
	tests := []struct {
		name   string
		stream []byte
		want   error
	}{
		{
			name:   "a whole body",
			stream: stream,
		},
		{
			name:   "a body cut in the middle",
			stream: stream[:len(stream)/2],
			want:   errBadGzip,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			readers := &gzipReaders{}
			requireReaderComesBack(t, readers, func() {
				body := &httpBody{
					transport: &transportReader{
						reader: bytes.NewReader(tt.stream),
					},
					negotiated: negotiatedBody{
						Encoding: gzipEncoding,
					},
					gzip:  readers,
					codec: decodeCodec(newEvents(testOptions())),
				}
				if _, err := body.read(); !errors.Is(err, tt.want) {
					t.Fatalf("read = %v, want %v", err, tt.want)
				}
			})
		})
	}
}

type failingReader struct {
	err error
}

func (f failingReader) Read([]byte) (int, error) {
	return 0, f.err
}

var errClientGone = errors.New("client went away")

func TestHTTPBodyReadErrorsAreClassified(t *testing.T) {
	tests := []struct {
		name string
		args bodyReadCase
		want bodyOutcome
	}{
		{
			name: "identity body cut by the transport",
			args: bodyReadCase{
				encoding: identityEncoding,
				length:   -1,
				body:     io.MultiReader(bytes.NewReader(encodedSpans(t)), clientGone()),
			},
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: interruptedText,
			},
		},
		{
			name: "gzip body cut by the transport",
			args: bodyReadCase{
				encoding: gzipEncoding,
				length:   -1,
				body:     clientGone(),
			},
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: interruptedText,
			},
		},
		{
			name: "identity body of a whole request",
			args: bodyReadCase{
				encoding: identityEncoding,
				length:   int64(len(encodedSpans(t))),
				body:     bytes.NewReader(encodedSpans(t)),
			},
			want: bodyOutcome{
				Status: statusAccepted,
				Spans:  1,
			},
		},
		{
			name: "identity body without a byte",
			args: bodyReadCase{
				encoding: identityEncoding,
				body:     strings.NewReader(""),
			},
			want: bodyOutcome{
				Status: statusAccepted,
			},
		},
		{
			name: "identity body that is not a request",
			args: bodyReadCase{
				encoding: identityEncoding,
				length:   -1,
				body:     strings.NewReader(garbageAfterStream),
			},
			want: bodyOutcome{
				Status:  http.StatusBadRequest,
				Message: undecodableText,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := readOutcome(t, tt.args)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestABrokenGzipBodyOfACanceledRequestIsStillBadGzip(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, tracesURL, strings.NewReader(garbageAfterStream))
	want := bodyOutcome{
		Status:  http.StatusBadRequest,
		Message: badGzipText,
	}
	if diff := cmp.Diff(want, readRequestOutcome(t, request, gzipEncoding)); diff != "" {
		t.Errorf("a body that arrived whole and is not gzip (-want +got):\n%s", diff)
	}
}

func clientGone() failingReader {
	return failingReader{
		err: errClientGone,
	}
}

func heldHTTPHeapPerRequest(t *testing.T, wire []byte) int64 {
	t.Helper()
	holding := otlptest.NewHolding(heldHTTPRequests)
	receiver := &traceReceiver{
		acceptor: holding,
	}
	server := serveLoopback(t, newRunFixture(t, receiver), plainLoopback())
	request := exportOf(t)
	request.body = wire
	stream := request.encoded()
	clients := make([]*rawClient, 0, heldHTTPRequests)
	for range heldHTTPRequests {
		clients = append(clients, server.dial(t))
	}
	before := heaptest.InUse()
	for _, client := range clients {
		client.sendBytes(stream)
	}
	holding.WaitArrivals(t, heldHTTPRequests, nil)
	perRequest := (heaptest.InUse() - before) / heldHTTPRequests
	runtime.KeepAlive(stream)
	close(holding.Release)
	for _, client := range clients {
		if diff := cmp.Diff([]int{http.StatusOK}, client.statuses(1)); diff != "" {
			t.Errorf("held request statuses (-want +got):\n%s", diff)
		}
	}
	return perRequest
}

func TestHeldHTTPRequestsStayWithinTheMemoryBudget(t *testing.T) {
	budget := int64(ExportHeapRatio * MaxRecvMsgBytes)
	for _, shape := range otlptest.HeapShapes() {
		t.Run(shape.Name, func(t *testing.T) {
			perRequest := heldHTTPHeapPerRequest(t, otlptest.Encode(t, shape.Traces(t)))
			if perRequest > budget {
				t.Errorf("each held request takes %d bytes, budget %d (ExportHeapRatio × MaxRecvMsgBytes)", perRequest, budget)
			}
			t.Logf("held heap per HTTP request before the last span is validated: %.1f MiB", float64(perRequest)/(1<<20))
		})
	}
}
