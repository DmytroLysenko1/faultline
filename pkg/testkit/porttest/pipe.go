package porttest

import (
	"context"
	"net"
	"net/netip"
	"sync"
)

type PipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func NewPipeListener() *PipeListener {
	return &PipeListener{
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *PipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *PipeListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *PipeListener) Addr() net.Addr {
	return LoopbackAddr()
}

func (l *PipeListener) Connect(ctx context.Context) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

func LoopbackAddr() net.Addr {
	return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(Loopback))
}
