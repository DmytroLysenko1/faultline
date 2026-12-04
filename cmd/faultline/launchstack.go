package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

func signalNotify(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

func newStack(life *rolestack.Lifecycle, roleClock rolestack.Clock, logger *slog.Logger) *rolestack.Stack {
	return &rolestack.Stack{
		Life:   life,
		Clock:  roleClock,
		Logger: logger,
	}
}

func constant(parts []membudget.Contribution) func() []membudget.Contribution {
	return func() []membudget.Contribution {
		return parts
	}
}
