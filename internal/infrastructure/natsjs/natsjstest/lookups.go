package natsjstest

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

const (
	unresolvedURL   = natsScheme + "faultline-missing.invalid:4222"
	unansweredURL   = "tls://" + "faultline-unanswered.invalid:4222"
	callersPatience = 4 * time.Second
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
	return nameServer(unresolvedURL, func(context.Context) error {
		return errNoNameServer
	})
}

func UnansweredName(tb testing.TB) *NameServer {
	tb.Helper()
	ended := make(chan struct{})
	tb.Cleanup(func() {
		close(ended)
	})
	return nameServer(unansweredURL, func(ctx context.Context) error {
		return unanswered(ctx, ended)
	})
}

func nameServer(url string, answer func(ctx context.Context) error) *NameServer {
	server := &NameServer{
		Dialer: &net.Dialer{},
		URL:    url,
	}
	server.Resolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			server.asked.Add(1)
			return nil, answer(ctx)
		},
	}
	return server
}

func unanswered(ctx context.Context, ended <-chan struct{}) error {
	deadline, bounded := ctx.Deadline()
	if bounded && time.Until(deadline) < callersPatience {
		<-ctx.Done()
		return ctx.Err()
	}
	<-ended
	return errNeverAnswered
}
