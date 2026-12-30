package rolestack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
)

var (
	ErrUnexpectedExit        = errors.New("component exited unexpectedly")
	errDuplicateComponent    = errors.New("component name is already taken")
	errComponentOutlivedStop = errors.New("component outlived its layer stop")
)

const EventComponentExit = "lifecycle.component_exit"

type incidentMark int

const (
	incidentNone incidentMark = iota
	incidentOwed
	incidentWritten
)

type UnitExitError struct {
	Component string
	Err       error
}

func (e *UnitExitError) Error() string {
	prefix := e.Component + ": " + ErrUnexpectedExit.Error()
	if e.Err == nil {
		return prefix
	}
	return prefix + ": " + e.Err.Error()
}

func (e *UnitExitError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrUnexpectedExit}
	}
	return []error{ErrUnexpectedExit, e.Err}
}

type supervised struct {
	stopping   bool
	unexpected bool
	claimed    bool
	err        error
	done       chan struct{}
}

func newSupervised() *supervised {
	return &supervised{
		done: make(chan struct{}),
	}
}

type supervisor struct {
	mu          sync.Mutex
	fail        context.CancelCauseFunc
	logger      *slog.Logger
	units       map[string]*supervised
	incident    incidentMark
	snapshotted bool
	first       error
	lateExit    error
	leaseExit   keptLeaseExit
}

func newSupervisor(fail context.CancelCauseFunc, logger *slog.Logger) *supervisor {
	return &supervisor{
		fail:   fail,
		logger: logger,
		units:  make(map[string]*supervised),
	}
}

func (s *supervisor) spawn(name string, run func() error) {
	current, fresh := s.register(name)
	if !fresh {
		s.refuse(name, errDuplicateComponent)
		return
	}
	go func() {
		s.exited(name, current, run())
	}()
}

func (s *supervisor) refuse(name string, err error) {
	s.exited(name, newSupervised(), err)
}

func (s *supervisor) register(name string) (*supervised, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.units[name]; taken {
		return nil, false
	}
	current := newSupervised()
	s.units[name] = current
	return current, true
}

func (s *supervisor) exited(name string, current *supervised, err error) {
	defer close(current.done)
	exit, opens := s.record(name, current, err)
	if exit == nil {
		return
	}
	s.logExit(exit, opens)
	s.fail(exit)
}

func (s *supervisor) record(name string, current *supervised, err error) (*UnitExitError, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current.err = err
	if current.stopping {
		return nil, false
	}
	current.unexpected = true
	exit := &UnitExitError{
		Component: name,
		Err:       err,
	}
	opens := s.incident == incidentNone
	if opens {
		s.incident = incidentOf(exit)
	}
	s.keep(exit)
	s.keepLeaseExit(exit)
	return exit, opens
}

func incidentOf(exit error) incidentMark {
	if errors.Is(exit, ownership.ErrLeaseLost) {
		return incidentOwed
	}
	return incidentWritten
}

func (s *supervisor) keep(exit *UnitExitError) {
	if s.snapshotted && s.lateExit == nil {
		s.lateExit = exit
	}
	if !s.snapshotted && s.first == nil {
		s.first = exit
	}
}

type keptLeaseExit struct {
	err            error
	beforeSnapshot bool
}

func (exit keptLeaseExit) stage(snapshotStage string) string {
	if exit.beforeSnapshot {
		return snapshotStage
	}
	return stageStopping
}

func (s *supervisor) keepLeaseExit(exit *UnitExitError) {
	if s.leaseExit.err == nil && errors.Is(exit, ownership.ErrLeaseLost) {
		s.leaseExit = keptLeaseExit{
			err:            exit,
			beforeSnapshot: !s.snapshotted,
		}
	}
}

func (s *supervisor) logExit(exit *UnitExitError, opens bool) {
	if opens && !errors.Is(exit, ownership.ErrLeaseLost) {
		s.logger.Error(EventComponentExit, "component", exit.Component, "error", exit)
		return
	}
	s.logger.Warn(EventComponentExit, "component", exit.Component, "error", exit, followupKey, true)
}

func (s *supervisor) stopping(names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range names {
		if current, known := s.units[name]; known {
			current.stopping = true
		}
	}
}

func (s *supervisor) wait(ctx context.Context, name string) (bool, error) {
	current, known := s.lookup(name)
	if !known {
		return true, nil
	}
	awaitExit(ctx, current)
	return s.claim(current)
}

func (s *supervisor) outlived(ctx context.Context, names ...string) error {
	var failures []error
	for _, name := range names {
		if err := s.unclaimed(ctx, name); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

func (s *supervisor) unclaimed(ctx context.Context, name string) error {
	current, known := s.lookup(name)
	if !known {
		return nil
	}
	awaitExit(ctx, current)
	if !hasExited(current) {
		return errComponentOutlivedStop
	}
	return s.leftover(current)
}

func (s *supervisor) lookup(name string) (*supervised, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, known := s.units[name]
	return current, known
}

func (s *supervisor) claim(current *supervised) (bool, error) {
	if !hasExited(current) {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current.claimed = true
	return true, current.stopError()
}

func (s *supervisor) leftover(current *supervised) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current.claimed {
		return nil
	}
	current.claimed = true
	return current.stopError()
}

func (u *supervised) stopError() error {
	if u.unexpected {
		return nil
	}
	return u.err
}

func (s *supervisor) snapshot(decide func(unit error) Outcome) Outcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshotted = true
	outcome := decide(s.first)
	if outcome.Level == slog.LevelError {
		s.incident = incidentWritten
	}
	return outcome
}

func (s *supervisor) late() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lateExit
}

func (s *supervisor) incidentOpened() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.incident != incidentNone
}

func (s *supervisor) lostLease() keptLeaseExit {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.leaseExit
}

func (s *supervisor) claimLeaseIncident() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	owes := s.incident != incidentWritten
	s.incident = incidentWritten
	return owes
}

func hasExited(current *supervised) bool {
	select {
	case <-current.done:
		return true
	default:
		return false
	}
}

func awaitExit(ctx context.Context, current *supervised) {
	select {
	case <-current.done:
	case <-ctx.Done():
	}
}
