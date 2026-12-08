package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

type timeSource interface {
	Now() time.Time
}

type phaseLog interface {
	Transition(next rolestack.State, reason string)
}

func signalNotify(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

func newStack(life *rolestack.Lifecycle, roleClock timeSource, logger *slog.Logger) *rolestack.Stack {
	return &rolestack.Stack{
		Life:   life,
		Clock:  roleClock,
		Logger: logger,
	}
}
