package processing

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	stepCloseFeed     stepName = "close_feed"
	stepDrainPipeline stepName = "drain_pipeline"
	stepCloseStore    stepName = "close_store"
	stepAwaitFeed     stepName = "await_feed"
	stepReleaseLease  stepName = "release_lease"

	pipelineDrainBudget  = 3500 * time.Millisecond
	pipelineCancelBudget = 500 * time.Millisecond
)

type Spawner interface {
	Spawn(component string, run func() error)
	Wait(ctx context.Context, component string) (bool, error)
}

type connSever interface {
	Sever(ctx context.Context) error
}

type feedCloser interface {
	Close()
	Wait(ctx context.Context) error
}

type storeCloser interface {
	Close(ctx context.Context) error
}

type Components struct {
	Lease    string
	Pipeline string
	Watch    string
}

type Budgets struct {
	StoreClose       time.Duration
	FeedWait         time.Duration
	LeaseRelease     time.Duration
	SeveredLeaseWait time.Duration
}

type Opened struct {
	Feed  feedCloser
	Store storeCloser
}

type Steps struct {
	Lease    func(ctx context.Context) (func(ctx context.Context) error, error)
	Conn     connSever
	Restore  func(ctx context.Context) (Opened, error)
	Pipeline func(ctx context.Context) error
	Watch    func(ctx context.Context, stop <-chan struct{}) error
}

type PartitionConfig struct {
	Steps      Steps
	Components Components
	Budgets    Budgets
	Clock      clock
}

type Running struct {
	spawner        Spawner
	config         *PartitionConfig
	stopped        chan struct{}
	closeStopped   func()
	opened         Opened
	leased         bool
	served         bool
	cancelRenew    context.CancelFunc
	cancelPipeline context.CancelFunc
}

func Start(ctx context.Context, spawner Spawner, config *PartitionConfig) (*Running, error) {
	running := newRunning(spawner, config)
	renew, err := config.Steps.Lease(ctx)
	if err != nil {
		return running, err
	}
	running.renew(ctx, renew)
	opened, err := config.Steps.Restore(ctx)
	running.opened = opened
	if err != nil {
		return running, err
	}
	running.serve(ctx)
	return running, nil
}

func newRunning(spawner Spawner, config *PartitionConfig) *Running {
	stopped := make(chan struct{})
	return &Running{
		spawner: spawner,
		config:  config,
		stopped: stopped,
		closeStopped: sync.OnceFunc(func() {
			close(stopped)
		}),
		cancelRenew:    func() {},
		cancelPipeline: func() {},
	}
}

func (r *Running) renew(ctx context.Context, renew func(ctx context.Context) error) {
	renewCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r.leased = true
	r.cancelRenew = cancel
	r.spawner.Spawn(r.config.Components.Lease, func() error {
		return renew(renewCtx)
	})
}

func (r *Running) serve(ctx context.Context) {
	pipelineCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	watchCtx := context.WithoutCancel(ctx)
	r.cancelPipeline = cancel
	r.served = true
	r.spawner.Spawn(r.config.Components.Pipeline, func() error {
		return r.config.Steps.Pipeline(pipelineCtx)
	})
	r.spawner.Spawn(r.config.Components.Watch, func() error {
		return r.config.Steps.Watch(watchCtx, r.stopped)
	})
}

type stepName string

type stopStep struct {
	name   stepName
	run    func(ctx context.Context) error
	budget time.Duration
	severs bool
}

func StopBudget(budgets Budgets) time.Duration {
	return pipelineDrainBudget + pipelineCancelBudget + budgets.StoreClose + budgets.FeedWait + budgets.LeaseRelease
}

func (r *Running) Stop(ctx context.Context) error {
	r.closeStopped()
	bounded, cancel := r.stopBounded(ctx)
	defer cancel()
	deadline, _ := bounded.Deadline()
	failures, abandoned := r.drain(bounded, deadline)
	releaseCtx, cancelRelease := ctxtime.Detached(bounded, r.config.Budgets.LeaseRelease)
	defer cancelRelease()
	return errors.Join(append(failures, runStopStep(releaseCtx, r.releaseStep(abandoned)))...)
}

func (r *Running) stopBounded(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, bounded := ctx.Deadline(); bounded {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, StopBudget(r.config.Budgets))
}

func (r *Running) drain(ctx context.Context, deadline time.Time) ([]error, bool) {
	drainCtx, cancel := context.WithDeadline(ctx, deadline.Add(-r.config.Budgets.LeaseRelease))
	defer cancel()
	steps := r.drainSteps()
	failures := make([]error, 0, len(steps)+1)
	abandoned := false
	for _, step := range steps {
		failure := runStopStep(drainCtx, step)
		abandoned = abandoned || step.severs && errors.Is(failure, ctxtime.ErrStepAbandoned)
		failures = append(failures, failure)
	}
	return failures, abandoned
}

func (r *Running) drainSteps() []stopStep {
	return []stopStep{
		{
			name: stepCloseFeed,
			run:  r.closeFeed,
		},
		{
			name:   stepDrainPipeline,
			run:    r.drainPipeline,
			budget: pipelineDrainBudget + pipelineCancelBudget,
		},
		{
			name:   stepCloseStore,
			run:    r.closeStore,
			budget: r.config.Budgets.StoreClose,
			severs: true,
		},
		{
			name:   stepAwaitFeed,
			run:    r.awaitFeed,
			budget: r.config.Budgets.FeedWait,
			severs: true,
		},
	}
}

func (r *Running) releaseStep(abandoned bool) stopStep {
	release := r.releaseLease
	if abandoned {
		release = r.severLease
	}
	return stopStep{
		name: stepReleaseLease,
		run:  release,
	}
}

func runStopStep(ctx context.Context, step stopStep) error {
	if step.budget == 0 {
		return stepFailure(step.name, step.run(ctx))
	}
	stepCtx, cancel := context.WithTimeout(ctx, step.budget)
	defer cancel()
	return stepFailure(step.name, step.run(stepCtx))
}

func stepFailure(name stepName, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", name, err)
}

func (r *Running) closeFeed(_ context.Context) error {
	if r.opened.Feed != nil {
		r.opened.Feed.Close()
	}
	return nil
}

func (r *Running) drainPipeline(ctx context.Context) error {
	if !r.served {
		return nil
	}
	drainCtx, cancel := context.WithTimeout(ctx, pipelineDrainBudget)
	defer cancel()
	if exited, err := r.spawner.Wait(drainCtx, r.config.Components.Pipeline); exited {
		return err
	}
	r.cancelPipeline()
	return r.await(ctx, r.config.Components.Pipeline)
}

func (r *Running) closeStore(ctx context.Context) error {
	if r.opened.Store == nil {
		return nil
	}
	closed := r.opened.Store.Close(ctx)
	if !r.served || errors.Is(closed, ctxtime.ErrStepAbandoned) {
		return closed
	}
	return errors.Join(closed, r.await(ctx, r.config.Components.Watch))
}

func (r *Running) awaitFeed(ctx context.Context) error {
	if r.opened.Feed == nil {
		return nil
	}
	return r.opened.Feed.Wait(ctx)
}

func (r *Running) releaseLease(ctx context.Context) error {
	if !r.leased {
		return nil
	}
	r.cancelRenew()
	return r.await(ctx, r.config.Components.Lease)
}

func (r *Running) severLease(ctx context.Context) error {
	if !r.leased {
		return nil
	}
	severed := r.config.Steps.Conn.Sever(ctx)
	r.cancelRenew()
	waitCtx, cancel := context.WithTimeout(ctx, r.config.Budgets.SeveredLeaseWait)
	defer cancel()
	return errors.Join(severed, r.await(waitCtx, r.config.Components.Lease))
}

func (r *Running) await(ctx context.Context, component string) error {
	_, err := ctxtime.AwaitExited(ctx, r.spawner, component)
	return err
}
