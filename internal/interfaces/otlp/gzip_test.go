package otlp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	grpcgzip "google.golang.org/grpc/encoding/gzip"

	"github.com/DmytroLysenko1/faultline/internal/application/ingest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

const (
	compressedMessage   = 1
	messagePrefixBytes  = 5
	gzipHeaderFlagsByte = 3
	gzipChecksumFromEnd = 8
	reservedHeaderFlag  = 0x80
)

type zippedAnswer struct {
	Code  codes.Code
	Spans int
}

type zippedPort struct {
	client *http.Client
	target string
	spans  chan int
}

func startZippedPort(t *testing.T) zippedPort {
	t.Helper()
	spans := make(chan int, 1)
	acceptor := func(_ context.Context, command ingest.AcceptCommand) (ingest.AcceptResult, error) {
		spans <- command.SpanCount
		return ingest.AcceptResult{}, nil
	}
	listener := porttest.Listen(t)
	settings := options(&logtest.Buffer{}, clocktest.NewManual(time.Unix(0, 0)))
	serveTapped(t, listener, acceptor, otlp.NewTap(otlptest.Admitting(), settings), settings)
	protocols := &http.Protocols{}
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{
		Protocols: protocols,
	}
	t.Cleanup(transport.CloseIdleConnections)
	return zippedPort{
		client: &http.Client{
			Transport: transport,
		},
		target: "http://" + listener.Addr().String() + exportMethod,
		spans:  spans,
	}
}

func (p zippedPort) send(t *testing.T, stream []byte) zippedAnswer {
	t.Helper()
	message := make([]byte, messagePrefixBytes, messagePrefixBytes+len(stream))
	message[0] = compressedMessage
	binary.BigEndian.PutUint32(message[1:], uint32(len(stream)))
	post, err := http.NewRequestWithContext(t.Context(), http.MethodPost, p.target, bytes.NewReader(append(message, stream...)))
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	post.Header.Set(otlptest.AuthorizationHeader, otlptest.BearerScheme+otlptest.Token)
	post.Header.Set("Content-Type", "application/grpc")
	post.Header.Set("Te", "trailers")
	post.Header.Set("Grpc-Encoding", grpcgzip.Name)
	response, err := p.client.Do(post)
	if err != nil {
		t.Fatalf("send the request: %v", err)
	}
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("close the answer: %v", err)
	}
	return p.answer(t, response)
}

func (p zippedPort) answer(t *testing.T, response *http.Response) zippedAnswer {
	t.Helper()
	text := response.Trailer.Get(grpcStatusHeader)
	if text == "" {
		text = response.Header.Get(grpcStatusHeader)
	}
	code, err := strconv.ParseUint(text, 10, 32)
	if err != nil {
		t.Fatalf("status of the answer: %v", err)
	}
	answered := zippedAnswer{
		Code: codes.Code(code),
	}
	if answered.Code == codes.OK {
		answered.Spans = <-p.spans
	}
	return answered
}

func flipped(stream []byte, at int, bits byte) []byte {
	changed := bytes.Clone(stream)
	changed[at] ^= bits
	return changed
}

func TestGRPCAnswersEveryKindOfGzipStream(t *testing.T) {
	const sent = 3
	_, stream := compressedRequest(t, requestOf(sent))
	port := startZippedPort(t)
	tests := []struct {
		name string
		args []byte
		want zippedAnswer
	}{
		{
			name: "whole stream",
			args: stream,
			want: zippedAnswer{
				Spans: sent,
			},
		},
		{
			name: "two members make one request",
			args: append(bytes.Clone(stream), stream...),
			want: zippedAnswer{
				Spans: 2 * sent,
			},
		},
		{
			name: "cut trailer",
			args: stream[:len(stream)-1],
			want: zippedAnswer{
				Code: codes.Internal,
			},
		},
		{
			name: "bad checksum",
			args: flipped(stream, len(stream)-gzipChecksumFromEnd, 1),
			want: zippedAnswer{
				Code: codes.Internal,
			},
		},
		{
			name: "garbage after the stream",
			args: append(bytes.Clone(stream), "garbage"...),
			want: zippedAnswer{
				Code: codes.Internal,
			},
		},
		{
			name: "not gzip at all",
			args: []byte("not gzip at all"),
			want: zippedAnswer{
				Code: codes.Internal,
			},
		},
		{
			name: "reserved header flag",
			args: flipped(stream, gzipHeaderFlagsByte, reservedHeaderFlag),
			want: zippedAnswer{
				Code: codes.Internal,
			},
		},
		{
			name: "bomb one byte over the limit",
			args: zipped(t, make([]byte, otlp.MaxRecvMsgBytes+1)),
			want: zippedAnswer{
				Code: codes.ResourceExhausted,
			},
		},
		{
			name: "whole stream after the refused ones",
			args: stream,
			want: zippedAnswer{
				Spans: sent,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, port.send(t, tt.args)); diff != "" {
				t.Errorf("answer mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
