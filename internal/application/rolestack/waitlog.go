package rolestack

import (
	"context"
	"log/slog"
	"strings"
)

const (
	lineBreak = "\n"
	lineJoin  = "; "
)

type WaitHint string

const NoHint WaitHint = ""

type StreamWait struct {
	Reminder
	Warned    map[string]bool
	Current   string
	LastError string
	Hint      WaitHint
}

func NewStreamWait(hint WaitHint) *StreamWait {
	return &StreamWait{
		Warned: map[string]bool{},
		Hint:   hint,
	}
}

func (w *StreamWait) details() []any {
	return w.withHint("reason", w.Current, "last_error", w.LastError)
}

func (w *StreamWait) withHint(details ...any) []any {
	if w.Hint == NoHint {
		return details
	}
	return append(details, "hint", string(w.Hint))
}

type WaitLog struct {
	State  State
	Prefix string
	Phases PhaseLog
	Logger *slog.Logger
	Clock  Clock
}

func (l WaitLog) Keep(ctx context.Context, wait *StreamWait, reason string, err error) {
	wait.Current = reason
	wait.LastError = strings.ReplaceAll(err.Error(), lineBreak, lineJoin)
	if wait.Began.IsZero() {
		l.enter(wait, reason)
	}
	if !wait.Warned[reason] {
		wait.Warned[reason] = true
		l.Logger.WarnContext(ctx, l.Prefix+reason, wait.withHint("error", wait.LastError)...)
	}
	wait.Remind(ctx, l.Logger, l.Clock.Now())
}

func (l WaitLog) enter(wait *StreamWait, reason string) {
	now := l.Clock.Now()
	wait.Reminder = Reminder{
		State:  l.State,
		Level:  slog.LevelWarn,
		Began:  now,
		Next:   now.Add(WaitReportPeriod),
		Detail: wait.details,
	}
	l.Phases.Transition(l.State, reason)
}
