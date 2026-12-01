package natsjs

import (
	"context"
	"time"
)

const (
	ProbePeriod = 10 * time.Minute
	StaleStreak = 3
)

type WriteGuard struct {
	Period  time.Duration
	Reprobe <-chan *Link
	Probe   func(ctx context.Context, link *Link)
}

func (g *WriteGuard) Run(ctx context.Context, links []*Link) {
	ticker := time.NewTicker(g.Period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.probeAll(ctx, links)
		case link := <-g.Reprobe:
			g.Probe(ctx, link)
		}
	}
}

func (g *WriteGuard) probeAll(ctx context.Context, links []*Link) {
	for _, link := range links {
		g.Probe(ctx, link)
	}
}
