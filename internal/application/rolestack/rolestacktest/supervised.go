package rolestacktest

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

type exit struct {
	err  error
	done chan struct{}
}

type Supervised struct {
	Events *logtest.EventLog
	Waits  func(ctx context.Context, name string) (bool, error)
	mu     sync.Mutex
	exits  map[string][]*exit
}

func Idle() *Supervised {
	return &Supervised{}
}

func Returns(exited bool, err error) *Supervised {
	return &Supervised{
		Waits: func(context.Context, string) (bool, error) {
			return exited, err
		},
	}
}

func (s *Supervised) Spawn(name string, run func() error) {
	current := &exit{
		done: make(chan struct{}),
	}
	s.mu.Lock()
	if s.exits == nil {
		s.exits = make(map[string][]*exit)
	}
	s.exits[name] = append(s.exits[name], current)
	s.mu.Unlock()
	go func() {
		defer close(current.done)
		current.err = run()
	}()
}

func (s *Supervised) Wait(ctx context.Context, name string) (bool, error) {
	if s.Events != nil {
		s.Events.Add("wait " + name)
	}
	exited, err := s.awaitRuns(ctx, name)
	if s.Waits != nil {
		return s.Waits(ctx, name)
	}
	return exited, err
}

func (s *Supervised) awaitRuns(ctx context.Context, name string) (bool, error) {
	s.mu.Lock()
	runs := slices.Clone(s.exits[name])
	s.mu.Unlock()
	errs := make([]error, 0, len(runs))
	for _, current := range runs {
		select {
		case <-current.done:
		case <-ctx.Done():
		}
		if !current.exited() {
			return false, nil
		}
		errs = append(errs, current.err)
	}
	return true, errors.Join(errs...)
}

func (e *exit) exited() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}
