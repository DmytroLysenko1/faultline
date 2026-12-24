package otlptest

import (
	"net"

	"google.golang.org/grpc/test/bufconn"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/porttest"
)

type MemoryListener struct {
	*bufconn.Listener
}

func ListenInMemory(bufferBytes int) *MemoryListener {
	return &MemoryListener{
		Listener: bufconn.Listen(bufferBytes),
	}
}

func (*MemoryListener) Addr() net.Addr {
	return porttest.LoopbackAddr()
}
