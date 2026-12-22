package otlp

import (
	"context"
	"fmt"
	"sync"
)

type handlersInFlight struct {
	mu     sync.Mutex
	count  int
	closed bool
	idle   chan struct{}
}

func newHandlersInFlight() *handlersInFlight {
	return &handlersInFlight{
		idle: make(chan struct{}),
	}
}

func (f *handlersInFlight) enter() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	f.count++
	return true
}

func (f *handlersInFlight) leave() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.count--
	f.closeIdleWhenDone()
}

func (f *handlersInFlight) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.closed = true
	f.closeIdleWhenDone()
}

func (f *handlersInFlight) closeIdleWhenDone() {
	if f.closed && f.count == 0 {
		close(f.idle)
	}
}

func (f *handlersInFlight) wait(ctx context.Context) error {
	select {
	case <-f.idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the http handlers in flight: %w", context.Cause(ctx))
	}
}
