package natsjs

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

const socketWriteBudget = 2 * time.Second

var errSocketWrite = errors.New("write to the nats socket")

func socketWriteOptions(options *settled, dialTimeout time.Duration, wire *wire) []nats.Option {
	return []nats.Option{
		nats.FlusherTimeout(socketWriteBudget),
		nats.SkipHostLookup(),
		nats.SetCustomDialer(cuttingDialer{
			dialer: newHostDialer(options, dialTimeout),
			wire:   wire,
		}),
	}
}

type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type cuttingDialer struct {
	dialer contextDialer
	wire   *wire
}

func (d cuttingDialer) Dial(network, address string) (net.Conn, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.wire.dialing(cancel); err != nil {
		return nil, err
	}
	conn, err := d.dialer.DialContext(ctx, network, address)
	if err != nil {
		d.wire.dialFailed()
		return nil, fmt.Errorf("dial a nats server: %w", err)
	}
	held := &cutConn{
		Conn: conn,
	}
	if err := d.wire.dialed(held); err != nil {
		return nil, err
	}
	return held, nil
}

type cutConn struct {
	net.Conn

	cut     atomic.Pointer[error]
	writing atomic.Int64
}

func (c *cutConn) Write(data []byte) (int, error) {
	c.writing.Add(1)
	defer c.writing.Add(-1)
	written, err := c.Conn.Write(data)
	if err == nil {
		return written, nil
	}
	failure := fmt.Errorf("%w: %w", errSocketWrite, err)
	c.cut.CompareAndSwap(nil, &failure)
	return written, errors.Join(failure, c.closeOnce())
}

func (c *cutConn) closeOnce() error {
	err := c.Close()
	if err == nil || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return fmt.Errorf("close the nats socket: %w", err)
}

func (c *cutConn) Read(data []byte) (int, error) {
	read, err := c.Conn.Read(data)
	cut := c.cut.Load()
	if err == nil || cut == nil {
		return read, err //nolint:wrapcheck // crypto/tls compares the read error with io.EOF, a wrapped one breaks it
	}
	return read, *cut
}
