package natsjs

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/nats-io/nats.go"
)

const socketWriteBudget = 2 * time.Second

func socketWriteOptions(dialTimeout time.Duration) []nats.Option {
	return []nats.Option{
		nats.FlusherTimeout(socketWriteBudget),
		nats.SkipHostLookup(),
		nats.SetCustomDialer(cuttingDialer{
			dialer: &net.Dialer{
				Timeout: dialTimeout,
			},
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
}

func (c *cutConn) Write(data []byte) (int, error) {
	written, err := c.Conn.Write(data)
	if err == nil {
		return written, nil
	}
	closeErr := c.Close()
	if errors.Is(closeErr, net.ErrClosed) {
		closeErr = nil
	}
	return written, fmt.Errorf("write to the nats socket: %w", errors.Join(err, closeErr))
}
