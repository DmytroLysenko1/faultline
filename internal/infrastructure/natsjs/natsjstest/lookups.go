package natsjstest

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

const (
	unansweredURL   = "tls://" + "faultline-unanswered.invalid:4222"
	callersPatience = 4 * time.Second
)

var errNeverAnswered = errors.New("the name server of this test never answers")

func UnansweredLookup(tb testing.TB) *Endpoint {
	tb.Helper()
	endpoint := &Endpoint{
		URL: unansweredURL,
	}
	ended := make(chan struct{})
	machine := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			endpoint.accepted.Add(1)
			return nil, unanswered(ctx, ended)
		},
	}
	tb.Cleanup(func() {
		close(ended)
		net.DefaultResolver = machine
	})
	return endpoint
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
