package httpstop

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const CloseWait = 100 * time.Millisecond

var ErrHardStillRunning = errors.New("hard stop still running")

type Server struct {
	Soft  func(ctx context.Context) error
	Hard  func() error
	Grace time.Duration
}

func StopBudget(grace time.Duration) time.Duration {
	return grace + CloseWait
}

type Running struct {
	Server     Server
	Supervisor rolestack.Supervisor
	Component  string
	Layer      string
	Logger     *slog.Logger
}

func StopAndAwait(ctx context.Context, running *Running) error {
	cause := soft(ctx, &running.Server)
	forced := forceAfter(ctx, cause, running.Server.Hard)
	exited, err := rolestack.AwaitExited(ctx, running.Supervisor, running.Component)
	if !exited {
		return abandoned(cause)
	}
	warn(ctx, running, forced)
	return err
}

func Blocking(stop func()) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		_, err := finishedWithin(ctx, func() error {
			stop()
			return nil
		})
		return err
	}
}

func forceAfter(ctx context.Context, cause error, stop func() error) error {
	if cause == nil {
		return nil
	}
	return errors.Join(cause, hard(ctx, stop))
}

func abandoned(cause error) error {
	if cause == nil {
		return ctxtime.ErrStepAbandoned
	}
	return fmt.Errorf("%w: %w", ctxtime.ErrStepAbandoned, cause)
}

func warn(ctx context.Context, running *Running, forced error) {
	if forced == nil {
		return
	}
	running.Logger.WarnContext(ctx, rolestack.EventForcedStop, "layer", running.Layer, "error", forced)
}

func soft(ctx context.Context, server *Server) error {
	graceCtx, cancel := context.WithTimeout(ctx, server.Grace)
	defer cancel()
	return server.Soft(graceCtx)
}

func hard(ctx context.Context, stop func() error) error {
	waitCtx, cancel := closeWaitOf(ctx)
	defer cancel()
	finished, err := finishedWithin(waitCtx, stop)
	if !finished {
		return ErrHardStillRunning
	}
	return err
}

func finishedWithin(ctx context.Context, stop func() error) (bool, error) {
	stopped := make(chan error, 1)
	go func() {
		stopped <- stop()
	}()
	select {
	case err := <-stopped:
		return true, err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func closeWaitOf(ctx context.Context) (context.Context, context.CancelFunc) {
	waitCtx, cancelWait := context.WithTimeout(context.WithoutCancel(ctx), CloseWait)
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return waitCtx, cancelWait
	}
	cappedCtx, cancelCapped := context.WithDeadline(waitCtx, deadline)
	return cappedCtx, func() {
		cancelCapped()
		cancelWait()
	}
}
