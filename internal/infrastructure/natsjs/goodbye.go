package natsjs

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const EventClosedByForce = "nats.closed_by_force"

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
	go c.Publish.drain()
	go c.Feed.NATS.Close()
	go c.Control.NATS.Close()
	return endLinks(ctx, c.Links())
}

func discard(ctx context.Context, links []*Link) error {
	for _, link := range links {
		go link.NATS.Close()
	}
	return endLinks(context.WithoutCancel(ctx), links)
}

func endLinks(ctx context.Context, links []*Link) error {
	bounded, cancel := ctxtime.Detached(ctx, CloseBudget)
	defer cancel()
	open := openAtTheCut(bounded, links)
	if len(open) == 0 {
		return nil
	}
	cut := make([]CutLink, 0, len(open))
	for _, link := range open {
		cut = append(cut, link.cut())
	}
	awaitClosed(bounded, open)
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
	return CutLink{
		Role:   l.Role,
		Reason: reason,
		Err:    err,
	}
}

func openAtTheCut(ctx context.Context, links []*Link) []*Link {
	end, _ := ctx.Deadline()
	graceful, cancel := context.WithDeadline(ctx, end.Add(-cutLead))
	defer cancel()
	awaitClosed(graceful, links)
	return slices.DeleteFunc(slices.Clone(links), (*Link).reportedClosed)
}

func awaitClosed(ctx context.Context, links []*Link) {
	for _, link := range links {
		select {
		case <-link.Closed:
		case <-ctx.Done():
			return
		}
	}
}

func (l *Link) reportedClosed() bool {
	select {
	case <-l.Closed:
		return true
	default:
		return false
	}
}
