package partition

import (
	"context"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
)

const (
	eventFeedCaughtUp = "lifecycle.feed_caught_up"

	catchUpPoll = time.Second
)

type watchedStore interface {
	Done() <-chan struct{}
	Err() error
}

type feedStats interface {
	Stats() feed.Stats
}

type catchUpWatch struct {
	Store  watchedStore
	Feed   feedStats
	Clock  rolestack.Clock
	Logger *slog.Logger
	Label  string
}

func (w *catchUpWatch) Run(ctx context.Context, stop <-chan struct{}) error {
	ticker := time.NewTicker(catchUpPoll)
	defer ticker.Stop()
	catchUp := ticker.C
	began := w.Clock.Now()
	for {
		select {
		case <-w.Store.Done():
			return w.storeEnded(stop)
		case <-stop:
			return nil
		case <-catchUp:
			catchUp = w.awaitCatchUp(ctx, ticker, began)
		}
	}
}

func (w *catchUpWatch) storeEnded(stop <-chan struct{}) error {
	select {
	case <-stop:
		return nil
	default:
		return w.Store.Err()
	}
}

func (w *catchUpWatch) awaitCatchUp(ctx context.Context, ticker *time.Ticker, began time.Time) <-chan time.Time {
	stats := w.Feed.Stats()
	if !stats.CaughtUp() {
		return ticker.C
	}
	ticker.Stop()
	w.Logger.InfoContext(ctx, eventFeedCaughtUp,
		"partition", w.Label,
		slog.Float64("elapsed_seconds", w.Clock.Now().Sub(began).Seconds()),
	)
	return nil
}
