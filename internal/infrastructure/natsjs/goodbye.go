package natsjs

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	CloseBudget  = 500 * time.Millisecond
	drainTimeout = 300 * time.Millisecond
	cutLead      = 150 * time.Millisecond
)

type CutLink struct {
	Role   string
	Reason CutReason
	Err    error
}

func (l CutLink) Cause() string {
	if l.Err == nil {
		return string(l.Reason)
	}
	return string(l.Reason) + ": " + l.Err.Error()
}

type CutError struct {
	Links []CutLink
}

func (e *CutError) Error() string {
	named := make([]string, 0, len(e.Links))
	for _, link := range e.Links {
		named = append(named, link.Role+": "+link.Cause())
	}
	return "nats links closed by force: " + strings.Join(named, ", ")
}

func (c *Conn) Close(ctx context.Context) error {
	bounded, cancel := ctxtime.Detached(ctx, CloseBudget)
	defer cancel()
	go c.Publish.drain()
	go c.Feed.NATS.Close()
	go c.Control.NATS.Close()
	open := unclosedAtTheCut(bounded, c.Links())
	if len(open) == 0 {
		return nil
	}
	cut := make([]CutLink, 0, len(open))
	for _, link := range open {
		cut = append(cut, link.cut())
	}
	unclosed(bounded, open)
	return &CutError{
		Links: cut,
	}
}

func (l *Link) drain() {
	if err := l.NATS.Drain(); err != nil {
		l.NATS.Close()
	}
}

func (l *Link) cut() CutLink {
	reason, err := l.wire.cut()
	go l.NATS.Close()
	return CutLink{
		Role:   l.Role,
		Reason: reason,
		Err:    err,
	}
}

func unclosedAtTheCut(ctx context.Context, links []*Link) []*Link {
	end, _ := ctx.Deadline()
	graceful, cancel := context.WithDeadline(ctx, end.Add(-cutLead))
	defer cancel()
	return unclosed(graceful, links)
}

func unclosed(ctx context.Context, links []*Link) []*Link {
	return slices.DeleteFunc(slices.Clone(links), func(link *Link) bool {
		return awaitClosed(ctx, link) == nil
	})
}
