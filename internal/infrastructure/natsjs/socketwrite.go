package natsjs

import (
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

const socketWriteBudget = 2 * time.Second

var errSocketWrite = errors.New("write to the nats socket")

func socketWriteOptions(options *settled, dialTimeout time.Duration) []nats.Option {
	return []nats.Option{
		nats.FlusherTimeout(socketWriteBudget),
		nats.SkipHostLookup(),
		nats.SetCustomDialer(cuttingDialer{
			dialer: newHostDialer(options, dialTimeout),
		}),
	}
}

type cuttingDialer struct {
	dialer nats.CustomDialer
}

func (d cuttingDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := d.dialer.Dial(network, address)
	if err != nil {
		return nil, fmt.Errorf("dial a nats server: %w", err)
	}
	return &cutConn{
		Conn: conn,
	}, nil
}

type cutConn struct {
	net.Conn

	cut atomic.Pointer[error]
}

func (c *cutConn) Write(data []byte) (int, error) {
	written, err := c.Conn.Write(data)
	if err == nil {
		return written, nil
	}
	failure := fmt.Errorf("%w: %w", errSocketWrite, err)
	c.cut.CompareAndSwap(nil, &failure)
	closeErr := c.Close()
	if errors.Is(closeErr, net.ErrClosed) {
		closeErr = nil
	}
	return written, errors.Join(failure, closeErr)
}

func (c *cutConn) Read(data []byte) (int, error) {
	read, err := c.Conn.Read(data) //nolint:wrapcheck // crypto/tls compares the read error with io.EOF, a wrapped one breaks it
	cut := c.cut.Load()
	if err == nil || cut == nil {
		return read, err
	}
	return read, *cut
}
