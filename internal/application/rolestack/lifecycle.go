package rolestack

import (
	"log/slog"
	"sync/atomic"
)

type State string

const EventState = "lifecycle.state"

const (
	StateStarting       State = "starting"
	StateConnecting     State = "connecting"
	StateWaitingStreams State = "waiting_streams"
	StateWaitingLease   State = "waiting_lease"
	StateWaitingTokens  State = "waiting_tokens"
	StateRestoring      State = "restoring"
	StateServing        State = "serving"
	StateDraining       State = "draining"
	StateAborting       State = "aborting"
	StateStopped        State = "stopped"
)

const (
	ReasonStarted       = "started"
	ReasonSignal        = "signal"
	ReasonComponentExit = "component_exit"
	ReasonShutdown      = "shutdown_complete"
	ReasonLaunched      = "launched"
	ReasonStartFailed   = "start_failed"
	ReasonUnexplained   = "unexplained"
	ReasonDialing       = "dialing"
	ReasonAcquiring     = "acquiring"
	ReasonLeaseAcquired = "lease_acquired"
)

type Lifecycle struct {
	ready  atomic.Bool
	served atomic.Bool
	logger *slog.Logger
}

func NewLifecycle(logger *slog.Logger) *Lifecycle {
	return &Lifecycle{
		logger: logger,
	}
}

func (l *Lifecycle) Transition(next State, reason string) {
	l.ready.Store(next == StateServing)
	l.logger.Info(EventState, "state", string(next), "reason", reason)
}

func (l *Lifecycle) Ready() bool {
	return l.ready.Load()
}

func (l *Lifecycle) Serve() {
	l.Transition(StateServing, ReasonStarted)
	l.served.Store(true)
}

func (l *Lifecycle) Finish(code ExitCode) {
	l.ready.Store(false)
	l.logger.Info(EventState, "state", string(StateStopped), "reason", ReasonShutdown, "code", int(code))
}

func (l *Lifecycle) Served() bool {
	return l.served.Load()
}

type ExitCode int

const (
	ExitOK      ExitCode = 0
	ExitFailure ExitCode = 1
	ExitConfig  ExitCode = 2
)
