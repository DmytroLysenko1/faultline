package otlptest

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	AnswerWithin   = 2 * time.Second
	BufconnAddress = "passthrough:///bufconn"
	TracesPath     = "/v1/traces"
	prefaceBytes   = 1

	grpcCompressedFlag = 1
	grpcPrefixBytes    = 5
	grpcStatusHeader   = "Grpc-Status"
)

func Dial(tb testing.TB, address string, settings ...grpc.DialOption) *grpc.ClientConn {
	tb.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		WithTestToken(),
	}, settings...)...)
	if err != nil {
		tb.Fatalf("NewClient: %v", err)
	}
	tb.Cleanup(func() {
		if err := conn.Close(); err != nil {
			tb.Errorf("close client: %v", err)
		}
	})
	return conn
}

func Post(ctx context.Context, client *http.Client, url string, request ptraceotlp.ExportRequest) (int, error) {
	body, err := request.MarshalProto()
	if err != nil {
		return 0, err
	}
	post, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	post.Header.Set(AuthorizationHeader, BearerScheme+Token)
	post.Header.Set("Content-Type", "application/x-protobuf")
	response, err := client.Do(post)
	if err != nil {
		return 0, err
	}
	return response.StatusCode, response.Body.Close()
}

func GRPCMessage(tb testing.TB, body []byte, compressed bool) []byte {
	tb.Helper()
	length := len(body)
	if length < 0 || length > math.MaxUint32 {
		tb.Fatalf("a grpc message of %d bytes has no length prefix", length)
		return nil
	}
	message := make([]byte, grpcPrefixBytes, grpcPrefixBytes+length)
	if compressed {
		message[0] = grpcCompressedFlag
	}
	binary.BigEndian.PutUint32(message[1:], uint32(length))
	return append(message, body...)
}

func GRPCStatus(response *http.Response) string {
	if status := response.Trailer.Get(grpcStatusHeader); status != "" {
		return status
	}
	return response.Header.Get(grpcStatusHeader)
}

func Answers(tb testing.TB, conn net.Conn) bool {
	tb.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(AnswerWithin)); err != nil {
		tb.Fatalf("deadline: %v", err)
	}
	read, err := io.ReadAtLeast(conn, make([]byte, prefaceBytes), prefaceBytes)
	return err == nil && read >= prefaceBytes
}

func Group(tb testing.TB, groups []slog.Attr, name string) map[string]any {
	tb.Helper()
	for _, group := range groups {
		if group.Key == name {
			return logtest.AttrValues(group.Value.Group())
		}
	}
	tb.Fatalf("no %s group in %v", name, groups)
	return nil
}
