package otlp

import (
	"testing"

	"google.golang.org/grpc/mem"
)

func TestBothPortsReadRequestsIntoTheBuffersOfGRPC(t *testing.T) {
	if got := decodeCodec(newEvents(testOptions())).Buffers; got != mem.DefaultBufferPool() {
		t.Errorf("requests are read into %T, want the default pool of grpc", got)
	}
}
