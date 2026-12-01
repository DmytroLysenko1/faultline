package main

import (
	"context"
	"log/slog"
	"strings"
)

const (
	lineBreak = "\n"
	lineJoin  = "; "
)

type waitHint string

const (
	noHint        waitHint = ""
	provisionHint waitHint = "run faultline provision"
)

type streamWait struct {
	reminder
	warned    map[string]bool
	current   string
	lastError string
	hint      waitHint
}

func newStreamWait(hint waitHint) *streamWait {
	return &streamWait{
		warned: map[string]bool{},
		hint:   hint,
	}
}

func (w *streamWait) details() []any {
	return w.withHint("reason", w.current, "last_error", w.lastError)
}

func (w *streamWait) withHint(details ...any) []any {
	if w.hint == noHint {
		return details
	}
	return append(details, "hint", string(w.hint))
}

type waitLog struct {
	state  lifecycleState
	prefix string
	phases phaseLog
	logger *slog.Logger
	clock  wallClock
}

func (l waitLog) keep(ctx context.Context, wait *streamWait, reason string, err error) {
	wait.current = reason
	wait.lastError = strings.ReplaceAll(err.Error(), lineBreak, lineJoin)
	if wait.began.IsZero() {
		l.enter(wait, reason)
	}
	if !wait.warned[reason] {
		wait.warned[reason] = true
		l.logger.WarnContext(ctx, l.prefix+reason, wait.withHint("error", wait.lastError)...)
	}
	wait.remind(ctx, l.logger, l.clock.Now())
}

func (l waitLog) enter(wait *streamWait, reason string) {
	now := l.clock.Now()
	wait.reminder = reminder{
		state:  l.state,
		level:  slog.LevelWarn,
		began:  now,
		next:   now.Add(waitReportPeriod),
		detail: wait.details,
	}
	l.phases.transition(l.state, reason)
}
