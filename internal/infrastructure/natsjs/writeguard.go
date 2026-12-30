package natsjs

import (
	"context"
	"time"

	"github.com/samber/lo"
)

const (
	ProbePeriod   = 10 * time.Minute
	StaleStreak   = 3
	RetryFirst    = 5 * time.Second
	RetryMax      = time.Minute
	maxRetryShift = 4
)

type WriteGuard struct {
	Period     time.Duration
	RetryFirst time.Duration
	Reprobe    <-chan *Link
	Probe      func(ctx context.Context, link *Link)
	Connected  func(link *Link) bool
	Jitter     func(delay time.Duration) time.Duration
}

func (g *WriteGuard) Run(ctx context.Context, links []*Link) {
	ticker := time.NewTicker(g.Period)
	defer ticker.Stop()
	var retry <-chan time.Time
	for {
		next, served := g.serveNext(ctx, ticker.C, retry, links)
		if !served {
			return
		}
		retry = g.arm(next, links)
	}
}

func (g *WriteGuard) serveNext(
	ctx context.Context,
	tick, retry <-chan time.Time,
	links []*Link,
) (<-chan time.Time, bool) {
	select {
	case <-ctx.Done():
		return nil, false
	case <-tick:
		g.probeAll(ctx, links)
	case link := <-g.Reprobe:
		g.Probe(ctx, link)
	case <-retry:
		g.probeAll(ctx, g.retryDue(links))
		return nil, true
	}
	return retry, true
}

func (g *WriteGuard) probeAll(ctx context.Context, links []*Link) {
	for _, link := range links {
		g.Probe(ctx, link)
	}
}

func (g *WriteGuard) arm(retry <-chan time.Time, links []*Link) <-chan time.Time {
	due := g.retryDue(links)
	if len(due) == 0 {
		return nil
	}
	if retry != nil {
		return retry
	}
	var delay time.Duration
	for _, link := range due {
		delay = max(delay, g.delayOf(link))
	}
	return time.After(g.Jitter(delay))
}

func (g *WriteGuard) retryDue(links []*Link) []*Link {
	return lo.Filter(links, func(link *Link, _ int) bool {
		return g.Connected(link) && link.UnresolvedStreak.Load() > 0
	})
}

func (g *WriteGuard) delayOf(link *Link) time.Duration {
	streak := link.UnresolvedStreak.Load()
	return min(g.RetryFirst<<min(streak-1, maxRetryShift), RetryMax, g.Period)
}
