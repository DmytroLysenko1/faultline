package rolestack

import (
	"context"
	"log/slog"
	"time"
)

const (
	EventStillWaiting = "lifecycle.still_waiting"
	EventForcedStop   = "lifecycle.forced_stop"
	WaitReportPeriod  = 30 * time.Second
)

type PhaseLog interface {
	Transition(next State, reason string)
}

type Reminder struct {
	State  State
	Level  slog.Level
	Began  time.Time
	Next   time.Time
	Detail func() []any
}

func (r *Reminder) Remind(ctx context.Context, logger *slog.Logger, now time.Time) {
	if now.Before(r.Next) {
		return
	}
	r.Next = now.Add(WaitReportPeriod)
	attrs := append([]any{
		"state", string(r.State),
		slog.Float64("elapsed_seconds", now.Sub(r.Began).Seconds()),
	}, r.Detail()...)
	logger.Log(ctx, r.Level, EventStillWaiting, attrs...)
}
