package partition

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type timeSource interface {
	Now() time.Time
}

const (
	componentLease      = "lease"
	componentPipeline   = "pipeline"
	componentCheckpoint = "checkpoint"

	stepAcquire        = "acquire"
	stepVerifyTopology = "verify_topology"
	stepResume         = "resume"
	stepPublishGraph   = "publish_graph"
	stepOpenFeed       = "open_feed"
	stepStartStore     = "start_store"
	stepBuildPipeline  = "build_pipeline"

	eventFeedResumed         = "lifecycle.feed_resumed"
	eventCheckpointDiscarded = "checkpoint.discarded"
	eventRecoveryUnused      = "checkpoint.recovery_unused"
	eventFeedUnprocessed     = "lifecycle.feed_unprocessed"
	eventCheckpointStopped   = "checkpoint.stopped"
	eventStatsFailed         = "pipeline.stats_failed"

	leaseAttemptBudget = 30 * time.Second
)

var (
	errRestoreTimeout   = errors.New("partition restore did not finish within its budget")
	errLeaseWaiting     = errors.New("partition lease not acquired within one attempt")
	errForeignPartition = errors.New("the reading is of a partition that is not served here")
)

type connSource interface {
	Conn() *natsjs.Conn
	Sever(ctx context.Context) error
}

type restoreStep struct {
	name string
	run  func(u *unit, ctx context.Context) error
}

type unit struct {
	config        *Config
	source        connSource
	graph         *memgraph.Store
	phases        rolestack.PhaseLog
	logger        *slog.Logger
	clock         timeSource
	runtime       timeSource
	provision     *streamwait.ProvisionWait
	label         string
	restoreBudget time.Duration
	leaseAttempt  time.Duration
	running       *processing.Running
	lease         *lease.Lease
	store         *checkpoint.Store
	resumed       processing.Resumed
	restored      selfalert.Totals
	feed          *feed.Feed
	sink          *checkpoint.Sink
	pipeline      *processing.Pipeline
	followed      atomic.Pointer[followed]
}

func ObservedLayer(
	config *Config,
	source connSource,
	graph *memgraph.Store,
	phases rolestack.PhaseLog,
) (rolestack.Layer, func(*tail.Reading) error, error) {
	if err := config.Options.Validate(); err != nil {
		return rolestack.Layer{}, nil, err
	}
	created := newUnit(config, source, graph, phases)
	return created.layer(), created.follow, nil
}

func newUnit(config *Config, source connSource, graph *memgraph.Store, phases rolestack.PhaseLog) *unit {
	created := &unit{
		config:        config,
		source:        source,
		graph:         graph,
		phases:        phases,
		logger:        config.Logger,
		clock:         config.Clock,
		runtime:       config.Clock,
		label:         natsjs.PartitionLabel(config.Options.Partition),
		restoreBudget: restoreBudget(config.Options.Limits.WorstCheckpointBytes()),
		leaseAttempt:  leaseAttemptBudget,
	}
	created.provision = created.provisionWait()
	return created
}

func (u *unit) provisionWait() *streamwait.ProvisionWait {
	return streamwait.NewProvisionWait(streamwait.Waits(u.phases, u.logger, u.clock))
}

func (u *unit) layer() rolestack.Layer {
	return rolestack.Layer{
		Name: u.label,
		Unit: u,
		Components: []string{
			u.component(componentLease),
			u.component(componentPipeline),
			u.component(componentCheckpoint),
		},
		StopBudget:    processing.StopBudget(stopBudgets()),
		Contributions: u.config.Contributions,
		Rules:         Rules(),
		Alerts:        u.config.alerts(),
		StatsGroups:   u.statsGroups,
		Sample:        u.sample,
		Ready:         u.ready,
	}
}

func (u *unit) component(part string) string {
	return u.label + "/" + part
}

func (u *unit) Start(ctx context.Context, sup rolestack.Supervisor) error {
	running, err := processing.Start(ctx, sup, &processing.PartitionConfig{
		Steps: processing.Steps{
			Lease:    u.acquire,
			Conn:     u.source,
			Restore:  u.restore,
			Pipeline: u.runPipeline,
			Watch:    u.watch,
		},
		Components: processing.Components{
			Lease:    u.component(componentLease),
			Pipeline: u.component(componentPipeline),
			Watch:    u.component(componentCheckpoint),
		},
		Budgets: stopBudgets(),
		Clock:   u.runtime,
	})
	u.running = running
	return err
}

func (u *unit) Stop(ctx context.Context) error {
	if u.running == nil {
		return nil
	}
	err := u.running.Stop(ctx)
	u.logRemainder(ctx)
	return err
}

func (u *unit) acquire(ctx context.Context) (func(ctx context.Context) error, error) {
	u.phases.Transition(rolestack.StateWaitingLease, rolestack.ReasonAcquiring)
	held, err := u.awaitLease(ctx)
	if err != nil {
		return nil, &rolestack.StageError{
			Stage: u.component(stepAcquire),
			Err:   err,
		}
	}
	u.lease = held
	return held.Run, nil
}

func (u *unit) awaitLease(ctx context.Context) (*lease.Lease, error) {
	wait := newLeaseWait(u.clock.Now(), u.label)
	for {
		held, err := u.acquireOnce(ctx)
		waiting, err := u.waitedFor(ctx, wait, err)
		if !waiting || err != nil {
			return held, err
		}
	}
}

func (u *unit) waitedFor(ctx context.Context, leases *leaseWait, err error) (bool, error) {
	if streamwait.NotProvisioned(err) {
		return u.provision.Waited(ctx, err)
	}
	if !errors.Is(err, errLeaseWaiting) {
		return false, err
	}
	leases.attempted(err)
	leases.Remind(ctx, u.logger, u.clock.Now())
	return true, nil
}

func (u *unit) acquireOnce(ctx context.Context) (*lease.Lease, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, u.leaseAttempt)
	defer cancel()
	held, err := u.claim(attemptCtx)
	if err != nil && ctx.Err() == nil && attemptCtx.Err() != nil {
		return nil, fmt.Errorf("%w: %w", errLeaseWaiting, err)
	}
	return held, err
}

func (u *unit) claim(ctx context.Context) (*lease.Lease, error) {
	options := u.config.Options.Lease(u.logger)
	options.Clock = u.runtime
	held, notes, err := lease.Acquire(ctx, u.source.Conn(), options)
	streamwait.LogDrifts(ctx, u.logger, streamwait.EventStreamNotes, notes)
	return held, err
}

func (u *unit) restore(ctx context.Context) (processing.Opened, error) {
	if err := u.awaitProvisioned(ctx); err != nil {
		return u.opened(), &rolestack.StageError{
			Stage: u.component(stepVerifyTopology),
			Err:   err,
		}
	}
	u.phases.Transition(rolestack.StateRestoring, rolestack.ReasonLeaseAcquired)
	restoreCtx, cancel := context.WithTimeoutCause(ctx, u.restoreBudget, errRestoreTimeout)
	defer cancel()
	err := u.runRestore(restoreCtx)
	if err != nil && restoreCtx.Err() != nil {
		return u.opened(), errors.Join(err, context.Cause(restoreCtx))
	}
	if err != nil {
		return u.opened(), err
	}
	u.logResumed(ctx, u.feed.Standing().Position)
	return u.opened(), nil
}

func (u *unit) awaitProvisioned(ctx context.Context) error {
	return u.provision.Await(ctx, u.source.Conn(), u.config.Options.Streams, u.openStore)
}

func (u *unit) openStore(ctx context.Context) error {
	options := u.config.Options.Checkpoint(u.lease.Epoch)
	options.Clock = u.runtime
	store, notes, err := checkpoint.Open(ctx, u.source.Conn(), u.lease, options)
	u.store = store
	streamwait.LogDrifts(ctx, u.logger, streamwait.EventStreamNotes, notes)
	return err
}

func (u *unit) opened() processing.Opened {
	var opened processing.Opened
	if u.feed != nil {
		opened.Feed = u.feed
	}
	if u.store != nil {
		opened.Store = u.store
	}
	return opened
}

func restoreSteps() []restoreStep {
	return []restoreStep{
		{
			name: stepResume,
			run:  (*unit).resume,
		},
		{
			name: stepPublishGraph,
			run:  (*unit).publishGraph,
		},
		{
			name: stepOpenFeed,
			run:  (*unit).openFeed,
		},
		{
			name: stepStartStore,
			run:  (*unit).startStore,
		},
		{
			name: stepBuildPipeline,
			run:  (*unit).buildPipeline,
		},
	}
}

func (u *unit) runRestore(ctx context.Context) error {
	for _, step := range restoreSteps() {
		if err := step.run(u, ctx); err != nil {
			return &rolestack.StageError{
				Stage: u.component(step.name),
				Err:   err,
			}
		}
	}
	return nil
}

func (u *unit) resume(ctx context.Context) error {
	resumed, err := processing.Resume(ctx, u.store, resumeRequest(&u.config.Options, u.clock.Now()))
	if err != nil {
		return &RestoreError{
			Err:         err,
			Attempts:    resumed.Attempts,
			Discardable: resumed.Discardable(err),
			Hint:        recoveryHint(u.config.Options.RecoveryEnv, resumed.Refused),
		}
	}
	u.resumed = resumed
	return nil
}

func (u *unit) publishGraph(ctx context.Context) error {
	snapshot := u.resumed.Builder.Snapshot()
	u.restored = selfalert.TotalsOf(snapshot)
	return u.graph.Publish(ctx, snapshot)
}

func (u *unit) openFeed(ctx context.Context) error {
	staked := u.resumed.Staked
	start := feed.Start{
		After:      staked.After,
		ReceivedAt: staked.ReceivedAt,
		Created:    staked.Created,
	}
	opened, err := feed.Open(ctx, u.source.Conn(), u.lease, start, u.config.feed(u.lease.Epoch, u.runtime))
	u.feed = opened
	return err
}

func (u *unit) startStore(ctx context.Context) error {
	sink, err := u.store.Start(ctx, u.feed)
	u.sink = sink
	return err
}

func (u *unit) buildPipeline(_ context.Context) error {
	built, err := processing.NewPipeline(u.feed, u.resumed.Builder, u.graph, u.sink, u.clock, u.config.cadence())
	if err != nil {
		return fmt.Errorf("build pipeline: %w", err)
	}
	built.ContinueFrom(&u.resumed)
	u.pipeline = built
	return nil
}

func (u *unit) runPipeline(ctx context.Context) error {
	return u.pipeline.Run(ctx)
}

func (u *unit) logResumed(ctx context.Context, after uint64) {
	resumed := &u.resumed
	u.logger.InfoContext(ctx, eventFeedResumed,
		"partition", u.label,
		"after", after,
		"epoch", u.lease.Epoch,
		"found", resumed.Found,
		"attempts", resumed.Attempts,
	)
	if resumed.DiscardCause != nil {
		u.logger.WarnContext(ctx, eventCheckpointDiscarded, "partition", u.label, "cause", resumed.DiscardCause)
		return
	}
	if u.config.Options.Recovery != nil {
		target := formatRecovery(*u.config.Options.Recovery)
		u.logger.WarnContext(ctx, eventRecoveryUnused, "partition", u.label, "target", target)
	}
}

func (u *unit) watch(ctx context.Context, stop <-chan struct{}) error {
	watch := &catchUpWatch{
		Store:  u.store,
		Feed:   u.feed,
		Clock:  u.clock,
		Logger: u.logger,
		Label:  u.label,
	}
	return watch.Run(ctx, stop)
}

func (u *unit) ready() bool {
	select {
	case <-u.lease.Lost():
		return false
	default:
	}
	return u.feed.Stats().Stop == feed.StopNone
}

func (u *unit) logRemainder(ctx context.Context) {
	if u.feed != nil {
		u.logUnprocessed(ctx, new(u.feed.Stats()))
	}
	if u.store != nil {
		u.logStoreStopped(ctx, new(u.store.Stats()))
	}
}

func (u *unit) logUnprocessed(ctx context.Context, stats *feed.Stats) {
	u.logger.InfoContext(ctx, eventFeedUnprocessed, "partition", u.label, "batches", stats.Unreleased())
}

func (u *unit) logStoreStopped(ctx context.Context, stats *checkpoint.Stats) {
	u.logger.InfoContext(ctx, eventCheckpointStopped,
		"partition", u.label,
		"committed_through", stats.CommittedThrough,
		"finals", stats.Finals,
		"left_at_stop", stats.LeftAtStop,
	)
}

func (u *unit) sample(ctx context.Context, sample *selfalert.Sample) {
	u.sampleJournal(sample)
	u.sampleGraph(ctx, sample)
}

func (u *unit) sampleGraph(ctx context.Context, sample *selfalert.Sample) {
	snapshot, err := u.graph.Latest(ctx)
	if err != nil {
		return
	}
	sample.Observe(snapshot, u.restored)
}

func (u *unit) statsGroups(ctx context.Context) []slog.Attr {
	snapshot, err := u.graph.Latest(ctx)
	if err != nil {
		u.logger.WarnContext(ctx, eventStatsFailed, "error", err)
		return u.progressGroups(nil)
	}
	timings := u.pipeline.TakeTimings()
	graph := statsAttrs(snapshot, u.config.Options.Limits.MaxPending, timings, u.clock.Now())
	return append(u.progressGroups(&timings), graph...)
}

type RestoreError struct {
	Err         error
	Attempts    int
	Discardable bool
	Hint        string
}

func (e *RestoreError) Error() string {
	return e.Err.Error()
}

func (e *RestoreError) Unwrap() error {
	return e.Err
}

type leaseWait struct {
	rolestack.Reminder
	partition string
	holder    string
	lastError error
}

func newLeaseWait(now time.Time, partition string) *leaseWait {
	wait := &leaseWait{
		partition: partition,
	}
	wait.Reminder = rolestack.NewReminder(rolestack.StateWaitingLease, slog.LevelInfo, now, wait.details)
	return wait
}

func (w *leaseWait) attempted(err error) {
	held, found := errors.AsType[*lease.HeldError](err)
	if found {
		w.Level, w.holder, w.lastError = slog.LevelInfo, held.Holder, nil
		return
	}
	w.Level, w.holder, w.lastError = slog.LevelWarn, "", err
}

func (w *leaseWait) details() []any {
	if w.lastError != nil {
		return []any{"partition", w.partition, "last_error", w.lastError}
	}
	return []any{"partition", w.partition, "holder", w.holder}
}
