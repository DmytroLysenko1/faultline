package natsjstest

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
)

const (
	unresolvedURL  = natsScheme + "faultline-missing.invalid:4222"
	unansweredHost = "faultline-unanswered.invalid"
)

var (
	errNoNameServer  = errors.New("this test has no name server")
	errNeverAnswered = errors.New("the name server of this test never answers")
)

type NameServer struct {
	*net.Resolver
	*net.Dialer

	URL   string
	asked atomic.Int64
}

func (s *NameServer) Asked() int64 {
	return s.asked.Load()
}

func UnresolvedName() *NameServer {
	server := &NameServer{
		Dialer: &net.Dialer{},
		URL:    unresolvedURL,
	}
	server.Resolver = &net.Resolver{
		PreferGo: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			server.asked.Add(1)
			return nil, errNoNameServer
		},
	}
	return server
}

type HungName struct {
	net.Dialer

	URL   string
	ended chan struct{}
	asked atomic.Int64
}

func UnansweredName(tb testing.TB) *HungName {
	tb.Helper()
	name := &HungName{
		URL:   "tls://" + unansweredHost + ":4222",
		ended: make(chan struct{}),
	}
	tb.Cleanup(func() {
		close(name.ended)
	})
	return name
}

func (n *HungName) Asked() int64 {
	return n.asked.Load()
}

func (n *HungName) LookupHost(ctx context.Context, host string) ([]string, error) {
	if host != unansweredHost {
		return new(net.Resolver).LookupHost(ctx, host)
	}
	n.asked.Add(1)
	select {
	case <-ctx.Done():
		return nil, &net.DNSError{
			Err:       ctx.Err().Error(),
			Name:      host,
			IsTimeout: true,
		}
	case <-n.ended:
		return nil, errNeverAnswered
	}
}
