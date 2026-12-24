package porttest

import (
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

func (l *PipeListener) Connect() net.Conn {
	client, server := net.Pipe()
	l.conns <- server
	return client
}

func LoopbackAddr() net.Addr {
	return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(Loopback))
}
