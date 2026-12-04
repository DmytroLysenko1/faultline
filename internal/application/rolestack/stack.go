package rolestack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const (
	stageServing  = string(StateServing)
	stageStarting = string(StateStarting)

	EventLayerStopped    = "lifecycle.layer_stopped"
	EventLayerStopFailed = "lifecycle.layer_stop_failed"

	exitGrace     = 100 * time.Millisecond
	stopGraceRuns = 2
)

var (
	errStopAbandoned       = errors.New("layer stop abandoned past its budget")
	errUndeclaredComponent = errors.New("component is not declared by its layer")
)

type Supervisor interface {
	Spawn(component string, run func() error)
	Wait(ctx context.Context, component string) (bool, error)
}

type Unit interface {
	Start(ctx context.Context, sup Supervisor) error
	Stop(ctx context.Context) error
}

type Layer struct {
	Name          string
	Unit          Unit
	Components    []string
	StopBudget    time.Duration
	Contributions func() []membudget.Contribution
	Rules         []Rule
	Thresholds    selfalert.Thresholds
	StatsGroups   func(ctx context.Context) []slog.Attr
	Sample        func(ctx context.Context, sample *selfalert.Sample)
	Ready         func() bool
}

func (l *Layer) StopWithin() time.Duration {
	return l.StopBudget + stopGraceRuns*exitGrace
}

func (l *Layer) supervisedBy(sup *supervisor) layerSupervisor {
	return layerSupervisor{
		sup:        sup,
		layer:      l.Name,
		components: l.Components,
	}
}

func (l *Layer) stopLogged(base context.Context, sup *supervisor, logger *slog.Logger, clock Clock) error {
	began := clock.Now()
	err := l.stopWithin(base, sup)
	elapsed := clock.Now().Sub(began)
	if err != nil {
		logger.WarnContext(base, EventLayerStopFailed,
			"layer", l.Name,
			slog.Float64("elapsed_seconds", elapsed.Seconds()),
			"error", err,
		)
		return err
	}
	logger.InfoContext(base, EventLayerStopped, "layer", l.Name, slog.Float64("elapsed_seconds", elapsed.Seconds()))
	return nil
}

func (l *Layer) stopAndAwait(base context.Context, sup *supervisor) error {
	err := l.stopUnit(base)
	return errors.Join(err, l.awaitComponents(base, sup))
}

func (l *Layer) stopUnit(base context.Context) error {
	ctx, cancel := context.WithTimeout(base, l.StopBudget)
	defer cancel()
	return l.Unit.Stop(ctx)
}

func (l *Layer) awaitComponents(base context.Context, sup *supervisor) error {
	ctx, cancel := context.WithTimeout(base, exitGrace)
	defer cancel()
	return sup.outlived(ctx, l.Components...)
}

func (l *Layer) stopWithin(base context.Context, sup *supervisor) error {
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- l.stopAndAwait(ctx, sup)
	}()
	watchdog := time.NewTimer(l.StopWithin())
	defer watchdog.Stop()
	select {
	case err := <-stopped:
		return err
	case <-watchdog.C:
		return errStopAbandoned
	}
}

type Stack struct {
	Layers        []Layer
	Life          *Lifecycle
	Clock         Clock
	Logger        *slog.Logger
	StatsInterval time.Duration
	entered       int
}

func (s *Stack) declaredOnce() error {
	duplicates := lo.FindDuplicates(s.components())
	if len(duplicates) == 0 {
		return nil
	}
	return &StageError{
		Stage: stageStarting,
		Err:   fmt.Errorf("%s: %w", strings.Join(duplicates, ", "), errDuplicateComponent),
	}
}

func (s *Stack) start(ctx context.Context, sup *supervisor) error {
	if err := s.declaredOnce(); err != nil {
		return err
	}
	for index := range s.Layers {
		if err := s.enter(ctx, sup, index); err != nil {
			return err
		}
	}
	return nil
}

func (s *Stack) components() []string {
	var names []string
	for index := range s.Layers {
		names = append(names, s.Layers[index].Components...)
	}
	return names
}

func (s *Stack) Contributions() []membudget.Contribution {
	return lo.FlatMap(s.Layers, func(current Layer, _ int) []membudget.Contribution {
		if current.Contributions == nil {
			return nil
		}
		return current.Contributions()
	})
}

func (s *Stack) WorstStop() time.Duration {
	var total time.Duration
	for index := range s.Layers {
		total += s.Layers[index].StopWithin()
	}
	return total
}

func (s *Stack) ownedRules() []Rule {
	return lo.FlatMap(s.Layers, func(current Layer, _ int) []Rule {
		return current.Rules
	})
}

func (s *Stack) enter(ctx context.Context, sup *supervisor, index int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.entered = index + 1
	current := &s.Layers[index]
	return current.Unit.Start(ctx, current.supervisedBy(sup))
}

func (s *Stack) stop(base context.Context, sup *supervisor) []StopFailure {
	var failures []StopFailure
	for index := range slices.Backward(s.Layers[:s.entered]) {
		current := &s.Layers[index]
		sup.stopping(current.Components...)
		if err := current.stopLogged(base, sup, s.Logger, s.Clock); err != nil {
			failures = append(failures, StopFailure{
				Layer: current.Name,
				Err:   err,
			},
			)
		}
	}
	return failures
}

func (s *Stack) stageAt(served bool) string {
	if served {
		return stageServing
	}
	if s.entered == 0 {
		return stageStarting
	}
	return s.Layers[s.entered-1].Name
}

type StageError struct {
	Stage string
	Err   error
	Hint  string
}

func (e *StageError) Error() string {
	return e.Stage + ": " + e.Err.Error()
}

func (e *StageError) Unwrap() error {
	return e.Err
}

type StopFailure struct {
	Layer string
	Err   error
}

type layerSupervisor struct {
	sup        *supervisor
	layer      string
	components []string
}

func (v layerSupervisor) Spawn(name string, run func() error) {
	if slices.Contains(v.components, name) {
		v.sup.spawn(name, run)
		return
	}
	v.sup.refuse(name, fmt.Errorf("layer %s: %w", v.layer, errUndeclaredComponent))
}

func (v layerSupervisor) Wait(ctx context.Context, name string) (bool, error) {
	if slices.Contains(v.components, name) {
		return v.sup.wait(ctx, name)
	}
	return true, fmt.Errorf("wait %s: %w", name, errUndeclaredComponent)
}

func Await(ctx context.Context, sup Supervisor, component string) error {
	_, err := AwaitExited(ctx, sup, component)
	return err
}

func AwaitExited(ctx context.Context, sup Supervisor, component string) (bool, error) {
	exited, err := sup.Wait(ctx, component)
	if !exited {
		return false, ctxtime.ErrStepAbandoned
	}
	return true, err
}

func WithoutSentinel(err, normal error) error {
	if errors.Is(err, normal) {
		return nil
	}
	return err
}
