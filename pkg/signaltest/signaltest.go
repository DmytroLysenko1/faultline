package signaltest

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

var ErrSignal = fmt.Errorf("test signal: %w", context.Canceled)

type Notify struct {
	trigger chan struct{}
	once    sync.Once
	Stops   atomic.Int32
}

func NewNotify() *Notify {
	return &Notify{
		trigger: make(chan struct{}),
	}
}

func (n *Notify) Context(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	go func() {
		select {
		case <-n.trigger:
			cancel(ErrSignal)
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		n.Stops.Add(1)
		cancel(context.Canceled)
	}
}

func (n *Notify) Send() {
	n.once.Do(func() {
		close(n.trigger)
	})
}

func AlreadySignalled(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	cancel(ErrSignal)
	return ctx, func() {
		cancel(context.Canceled)
	}
}
