package partition

import (
	"context"
	"log/slog"
	"time"
)

const (
	eventFeedReplayed = "lifecycle.feed_replayed"

	catchUpPoll = time.Second
)

type watchedStore interface {
	Done() <-chan struct{}
	Err() error
}

type replayedFeed interface {
	Replayed() (uint64, bool)
}

type catchUpWatch struct {
	Store  watchedStore
	Feed   replayedFeed
	Clock  timeSource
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
	through, replayed := w.Feed.Replayed()
	if !replayed {
		return ticker.C
	}
	ticker.Stop()
	w.Logger.InfoContext(ctx, eventFeedReplayed,
		"partition", w.Label,
		"through", through,
		"elapsed_seconds", w.Clock.Now().Sub(began).Seconds(),
	)
	return nil
}
