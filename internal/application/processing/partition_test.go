package processing_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
)

const (
	leaseComponent    = "p0/lease"
	pipelineComponent = "p0/pipeline"
	watchComponent    = "p0/checkpoint"

	storeCloseBudget   = 2 * time.Second
	feedWaitBudget     = time.Second
	leaseReleaseBudget = 3 * time.Second
	severedLeaseWait   = 500 * time.Millisecond
	lateRelease        = leaseReleaseBudget - 100*time.Millisecond
	shortStopDeadline  = 5 * time.Second
	overrunFeedClose   = 8 * time.Second

	eventCloseFeed        = "close feed"
	eventCloseStore       = "close store"
	eventSever            = "sever"
	eventRenewCanceled    = "renew canceled"
	eventPipelineDrained  = "pipeline drained"
	eventPipelineCanceled = "pipeline canceled"
	eventRestore          = "restore"

	waitLease    = "wait " + leaseComponent
	waitPipeline = "wait " + pipelineComponent
	waitWatch    = "wait " + watchComponent
)

var (
	errLeaseRefused  = errors.New("lease refused")
	errRestoreFailed = errors.New("restore failed")
	errPipelineExit  = errors.New("pipeline exit")
	errStoreTerminal = errors.New("store terminal")
	errWatchExit     = errors.New("watch exit")
	errSeverFailed   = errors.New("sever failed")
	errRenewLost     = fmt.Errorf("renew: %w", ownership.ErrLeaseLost)
)

type behaviour int

const (
	prompt behaviour = iota
	onCancel
	stuck
	late
)

type stopArgs struct {
	pipeline    behaviour
	store       behaviour
	feed        behaviour
	watch       behaviour
	renew       behaviour
	pipelineErr error
	terminal    error
	watchErr    error
	renewErr    error
	severErr    error
	leaseErr    error
	restoreErr  error
	opensNone   bool
	feedClose   time.Duration
	deadline    time.Duration
}

type stopWant struct {
	Events  []string
	Waits   []string
	Err     string
	Elapsed time.Duration
}

type stopRig struct {
	args       stopArgs
	events     *logtest.EventLog
	hold       chan struct{}
	feedClosed chan struct{}
	closeFeed  func()
}

func newStopRig(args stopArgs) *stopRig {
	feedClosed := make(chan struct{})
	return &stopRig{
		args:       args,
		events:     &logtest.EventLog{},
		hold:       make(chan struct{}),
		feedClosed: feedClosed,
		closeFeed: sync.OnceFunc(func() {
			close(feedClosed)
		}),
	}
}

func (r *stopRig) config() *processing.PartitionConfig {
	return &processing.PartitionConfig{
		Steps: processing.Steps{
			Lease: r.lease,
			Conn: rigConn{
				rig: r,
			},
			Restore:  r.restore,
			Pipeline: r.pipeline,
			Watch:    r.watch,
		},
		Components: processing.Components{
			Lease:    leaseComponent,
			Pipeline: pipelineComponent,
			Watch:    watchComponent,
		},
		Budgets: testBudgets(),
		Clock:   clock.System{},
	}
}

func testBudgets() processing.Budgets {
	return processing.Budgets{
		StoreClose:       storeCloseBudget,
		FeedWait:         feedWaitBudget,
		LeaseRelease:     leaseReleaseBudget,
		SeveredLeaseWait: severedLeaseWait,
	}
}

func (r *stopRig) lease(context.Context) (func(ctx context.Context) error, error) {
	if r.args.leaseErr != nil {
		return nil, r.args.leaseErr
	}
	return r.renew, nil
}

func (r *stopRig) renew(ctx context.Context) error {
	if r.args.renew == stuck {
		<-r.hold
		return r.args.renewErr
	}
	endAfterCancel(ctx, r.args.renew)
	r.events.Add(eventRenewCanceled)
	return r.args.renewErr
}

func (r *stopRig) restore(context.Context) (processing.Opened, error) {
	r.events.Add(eventRestore)
	if r.args.opensNone {
		return processing.Opened{}, r.args.restoreErr
	}
	return processing.Opened{
		Feed: rigFeed{
			rig: r,
		},
		Store: rigStore{
			rig: r,
		},
	}, r.args.restoreErr
}

func (r *stopRig) pipeline(ctx context.Context) error {
	switch r.args.pipeline {
	case prompt:
		<-r.feedClosed
		r.events.Add(eventPipelineDrained)
	case onCancel, late:
		endAfterCancel(ctx, r.args.pipeline)
		r.events.Add(eventPipelineCanceled)
	case stuck:
		<-r.hold
	}
	return r.args.pipelineErr
}

func (r *stopRig) watch(_ context.Context, stop <-chan struct{}) error {
	if r.args.watch == stuck {
		<-r.hold
		return r.args.watchErr
	}
	<-stop
	return r.args.watchErr
}

func endAfterCancel(ctx context.Context, current behaviour) {
	<-ctx.Done()
	if current == late {
		time.Sleep(lateRelease)
	}
}

func waitFor(ctx context.Context, current behaviour) error {
	if current != stuck {
		return nil
	}
	<-ctx.Done()
	return fmt.Errorf("%w: %w", ctxtime.ErrStepAbandoned, ctx.Err())
}

type rigConn struct {
	rig *stopRig
}

func (c rigConn) Sever(context.Context) error {
	c.rig.events.Add(eventSever)
	return c.rig.args.severErr
}

type rigFeed struct {
	rig *stopRig
}

func (f rigFeed) Close() {
	time.Sleep(f.rig.args.feedClose)
	f.rig.events.Add(eventCloseFeed)
	f.rig.closeFeed()
}

func (f rigFeed) Wait(ctx context.Context) error {
	return waitFor(ctx, f.rig.args.feed)
}

type rigStore struct {
	rig *stopRig
}

func (s rigStore) Close(ctx context.Context) error {
	s.rig.events.Add(eventCloseStore)
	if err := waitFor(ctx, s.rig.args.store); err != nil {
		return err
	}
	return s.rig.args.terminal
}

type stopRun struct {
	startErr error
	stopErr  error
	want     stopWant
}

func startAndStop(t *testing.T, args stopArgs) stopRun {
	t.Helper()
	rig := newStopRig(args)
	waits := &logtest.EventLog{}
	running, startErr := processing.Start(t.Context(), &rolestacktest.Supervised{
		Events: waits,
	}, rig.config())
	wall := clock.System{}
	began := wall.Now()
	stopCtx, cancel := stopContext(t, args.deadline)
	defer cancel()
	stopErr := running.Stop(stopCtx)
	elapsed := wall.Now().Sub(began)
	close(rig.hold)
	return stopRun{
		startErr: startErr,
		stopErr:  stopErr,
		want: stopWant{
			Events:  rig.events.List(),
			Waits:   waits.List(),
			Err:     errorText(stopErr),
			Elapsed: elapsed,
		},
	}
}

func stopContext(t *testing.T, deadline time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	if deadline == 0 {
		return context.WithCancel(t.Context())
	}
	return context.WithTimeout(t.Context(), deadline)
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestAStopClosesTheFeedDrainsThePipelineClosesTheStoreAndReleasesTheLeaseInOrder(t *testing.T) {
	tests := []struct {
		name    string
		args    stopArgs
		want    stopWant
		wantErr error
	}{
		{
			name: "a clean stop releases the lease without severing",
			args: stopArgs{},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore, eventRenewCanceled},
				Waits:  []string{waitPipeline, waitWatch, waitLease},
			},
		},
		{
			name: "a pipeline that drains in time reports its exit under the drain step",
			args: stopArgs{
				pipelineErr: errPipelineExit,
			},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore, eventRenewCanceled},
				Waits:  []string{waitPipeline, waitWatch, waitLease},
				Err:    "drain_pipeline: pipeline exit",
			},
			wantErr: errPipelineExit,
		},
		{
			name: "a pipeline that only exits once canceled is canceled after the drain budget",
			args: stopArgs{
				pipeline: onCancel,
			},
			want: stopWant{
				Events:  []string{eventRestore, eventCloseFeed, eventPipelineCanceled, eventCloseStore, eventRenewCanceled},
				Waits:   []string{waitPipeline, waitPipeline, waitWatch, waitLease},
				Elapsed: 3500 * time.Millisecond,
			},
		},
		{
			name: "a pipeline that never exits is given up after the drain and cancel budgets without severing",
			args: stopArgs{
				pipeline: stuck,
			},
			want: stopWant{
				Events:  []string{eventRestore, eventCloseFeed, eventCloseStore, eventRenewCanceled},
				Waits:   []string{waitPipeline, waitPipeline, waitWatch, waitLease},
				Err:     "drain_pipeline: stop step abandoned at its budget",
				Elapsed: 4 * time.Second,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a store wait abandoned at its budget severs the connection before the renewal is canceled",
			args: stopArgs{
				store: stuck,
			},
			want: stopWant{
				Events: []string{
					eventRestore,
					eventCloseFeed,
					eventPipelineDrained,
					eventCloseStore,
					eventSever,
					eventRenewCanceled,
				},
				Waits:   []string{waitPipeline, waitLease},
				Err:     "close_store: stop step abandoned at its budget: context deadline exceeded",
				Elapsed: 2 * time.Second,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a feed wait abandoned at its budget severs the connection before the renewal is canceled",
			args: stopArgs{
				feed: stuck,
			},
			want: stopWant{
				Events: []string{
					eventRestore,
					eventCloseFeed,
					eventPipelineDrained,
					eventCloseStore,
					eventSever,
					eventRenewCanceled,
				},
				Waits:   []string{waitPipeline, waitWatch, waitLease},
				Err:     "await_feed: stop step abandoned at its budget: context deadline exceeded",
				Elapsed: time.Second,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a checkpoint watcher that outlives the stop abandons the store and severs",
			args: stopArgs{
				watch: stuck,
			},
			want: stopWant{
				Events: []string{
					eventRestore,
					eventCloseFeed,
					eventPipelineDrained,
					eventCloseStore,
					eventSever,
					eventRenewCanceled,
				},
				Waits:   []string{waitPipeline, waitWatch, waitLease},
				Err:     "close_store: stop step abandoned at its budget",
				Elapsed: 2 * time.Second,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a store that fails without abandoning keeps the plain lease release",
			args: stopArgs{
				terminal: errStoreTerminal,
				watchErr: errWatchExit,
			},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore, eventRenewCanceled},
				Waits:  []string{waitPipeline, waitWatch, waitLease},
				Err:    "close_store: store terminal\nwatch exit",
			},
			wantErr: errWatchExit,
		},
		{
			name: "a lost lease is returned by the release step after the stop",
			args: stopArgs{
				renewErr: errRenewLost,
			},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore, eventRenewCanceled},
				Waits:  []string{waitPipeline, waitWatch, waitLease},
				Err:    "release_lease: renew: partition lease lost",
			},
			wantErr: ownership.ErrLeaseLost,
		},
		{
			name: "a renewal that ignores its cancel is given up at the release budget",
			args: stopArgs{
				renew: stuck,
			},
			want: stopWant{
				Events:  []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore},
				Waits:   []string{waitPipeline, waitWatch, waitLease},
				Err:     "release_lease: stop step abandoned at its budget",
				Elapsed: 3 * time.Second,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "a severed renewal that ignores its cancel is given up after the severed wait",
			args: stopArgs{
				store:    stuck,
				renew:    stuck,
				severErr: errSeverFailed,
			},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventPipelineDrained, eventCloseStore, eventSever},
				Waits:  []string{waitPipeline, waitLease},
				Err: "close_store: stop step abandoned at its budget: context deadline exceeded\n" +
					"release_lease: sever failed\nstop step abandoned at its budget",
				Elapsed: 2500 * time.Millisecond,
			},
			wantErr: errSeverFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := startAndStop(t, tt.args)
				if got.startErr != nil {
					t.Fatalf("Start = %v, want it served", got.startErr)
				}
				if !errors.Is(got.stopErr, tt.wantErr) {
					t.Errorf("Stop = %v, want %v", got.stopErr, tt.wantErr)
				}
				if diff := cmp.Diff(tt.want, got.want); diff != "" {
					t.Errorf("stop (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheLeaseReleaseIsReservedOutOfTheStopDeadline(t *testing.T) {
	tests := []struct {
		name    string
		args    stopArgs
		want    stopWant
		wantErr error
	}{
		{
			name: "a drain that overruns the parent deadline still leaves the release its full budget",
			args: stopArgs{
				pipeline: stuck,
				renew:    late,
				deadline: shortStopDeadline,
			},
			want: stopWant{
				Events:  []string{eventRestore, eventCloseFeed, eventCloseStore, eventRenewCanceled},
				Waits:   []string{waitPipeline, waitPipeline, waitWatch, waitLease},
				Err:     "drain_pipeline: stop step abandoned at its budget",
				Elapsed: shortStopDeadline - leaseReleaseBudget + lateRelease,
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
		{
			name: "without a parent deadline the release ends by the stop budget",
			args: stopArgs{
				pipeline:  stuck,
				renew:     stuck,
				feedClose: overrunFeedClose,
			},
			want: stopWant{
				Events:  []string{eventRestore, eventCloseFeed, eventCloseStore},
				Waits:   []string{waitPipeline, waitPipeline, waitWatch, waitLease},
				Err:     "drain_pipeline: stop step abandoned at its budget\nrelease_lease: stop step abandoned at its budget",
				Elapsed: processing.StopBudget(testBudgets()),
			},
			wantErr: ctxtime.ErrStepAbandoned,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := startAndStop(t, tt.args)
				if got.startErr != nil {
					t.Fatalf("Start = %v, want it served", got.startErr)
				}
				if !errors.Is(got.stopErr, tt.wantErr) {
					t.Errorf("Stop = %v, want %v", got.stopErr, tt.wantErr)
				}
				if diff := cmp.Diff(tt.want, got.want); diff != "" {
					t.Errorf("stop (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAPartitionThatDidNotServeStopsOnlyWhatItAcquired(t *testing.T) {
	tests := []struct {
		name    string
		args    stopArgs
		want    stopWant
		wantErr error
	}{
		{
			name: "a refused lease restores nothing and stops with nothing to do",
			args: stopArgs{
				leaseErr: errLeaseRefused,
			},
			want:    stopWant{},
			wantErr: errLeaseRefused,
		},
		{
			name: "a failed restore still closes the feed and the store it opened",
			args: stopArgs{
				restoreErr: errRestoreFailed,
			},
			want: stopWant{
				Events: []string{eventRestore, eventCloseFeed, eventCloseStore, eventRenewCanceled},
				Waits:  []string{waitLease},
			},
			wantErr: errRestoreFailed,
		},
		{
			name: "a restore that failed before it opened anything only releases the lease",
			args: stopArgs{
				restoreErr: errRestoreFailed,
				opensNone:  true,
			},
			want: stopWant{
				Events: []string{eventRestore, eventRenewCanceled},
				Waits:  []string{waitLease},
			},
			wantErr: errRestoreFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got := startAndStop(t, tt.args)
				if !errors.Is(got.startErr, tt.wantErr) {
					t.Errorf("Start = %v, want %v", got.startErr, tt.wantErr)
				}
				if got.stopErr != nil {
					t.Errorf("Stop = %v, want nothing to fail", got.stopErr)
				}
				if diff := cmp.Diff(tt.want, got.want); diff != "" {
					t.Errorf("stop (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestAPartitionStoppedTwiceClosesAgainWithoutFailing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newStopRig(stopArgs{})
		running, err := processing.Start(t.Context(), &rolestacktest.Supervised{}, rig.config())
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		first := running.Stop(t.Context())
		second := running.Stop(t.Context())
		close(rig.hold)
		got := []error{first, second}
		if diff := cmp.Diff([]error{nil, nil}, got, cmp.Comparer(errors.Is)); diff != "" {
			t.Errorf("stops (-want +got):\n%s", diff)
		}
		want := []string{
			eventRestore,
			eventCloseFeed,
			eventPipelineDrained,
			eventCloseStore,
			eventRenewCanceled,
			eventCloseFeed,
			eventCloseStore,
		}
		if diff := cmp.Diff(want, rig.events.List()); diff != "" {
			t.Errorf("events (-want +got):\n%s", diff)
		}
	})
}

func TestTheStopBudgetCoversTheDrainTheCancelAndEveryStepButTheSeveredWait(t *testing.T) {
	if diff := cmp.Diff(10*time.Second, processing.StopBudget(testBudgets())); diff != "" {
		t.Errorf("stop budget (-want +got):\n%s", diff)
	}
}
