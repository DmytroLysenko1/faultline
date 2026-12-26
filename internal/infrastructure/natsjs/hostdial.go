package natsjs

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const noAddressFound = "the lookup found no address"

type hostNetwork interface {
	LookupHost(ctx context.Context, host string) ([]string, error)
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

type machineNetwork struct {
	net.Resolver
	net.Dialer
}

type hostDialer struct {
	network hostNetwork
	clock   clock
	timeout time.Duration
}

func newHostDialer(options *settled, timeout time.Duration) hostDialer {
	return hostDialer{
		network: options.hostNetwork(),
		clock:   options.Clock,
		timeout: timeout,
	}
}

func (o *settled) hostNetwork() hostNetwork {
	if o.Network != nil {
		return o.Network
	}
	return &machineNetwork{
		Resolver: net.Resolver{
			Dial: dialNameServer,
		},
	}
}

func dialNameServer(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, network, address)
	if err != nil {
		return nil, fmt.Errorf("dial a name server: %w", err)
	}
	context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.Canceled) {
			_ = conn.Close()
		}
	})
	return conn, nil
}

func (d hostDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	addresses, err := d.shuffledAddresses(ctx, address)
	if err != nil {
		return nil, err
	}
	failures := make([]error, 0, len(addresses))
	for index, resolved := range addresses {
		conn, err := d.dialShare(ctx, network, resolved, len(addresses)-index)
		if err == nil {
			return conn, nil
		}
		failures = append(failures, err)
	}
	return nil, errors.Join(failures...)
}

func (d hostDialer) shuffledAddresses(ctx context.Context, address string) ([]string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("split a nats address: %w", err)
	}
	found, err := d.network.LookupHost(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("look a nats host up: %w", err)
	}
	if len(found) == 0 {
		return nil, fmt.Errorf("look a nats host up: %w", &net.DNSError{
			Err:  noAddressFound,
			Name: host,
		})
	}
	addresses := lo.Map(found, func(ip string, _ int) string {
		return net.JoinHostPort(ip, port)
	})
	rand.Shuffle(len(addresses), func(i, j int) { //nolint:gosec // G404: the order of the addresses is not a secret
		addresses[i], addresses[j] = addresses[j], addresses[i]
	})
	return addresses, nil
}

func (d hostDialer) dialShare(ctx context.Context, network, address string, untried int) (net.Conn, error) {
	left, _ := ctxtime.Remaining(ctx, d.clock)
	share, cancel := context.WithTimeout(ctx, left/time.Duration(untried))
	defer cancel()
	conn, err := d.network.DialContext(share, network, address)
	if err != nil {
		return nil, fmt.Errorf("dial a nats address: %w", err)
	}
	return conn, nil
}
