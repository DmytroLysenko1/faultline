package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	layerConn           = "conn"
	componentConn       = "conn"
	componentWriteProbe = "write_probe"
	stageConnDial       = "conn/dial"

	eventNATSUnreachable = "nats.unreachable"
	eventStillWaiting    = "lifecycle.still_waiting"

	connCloseBudget    = 500 * time.Millisecond
	dialPause          = 2 * time.Second
	waitReportPeriod   = 30 * time.Second
	connectionsPerDial = 3
	connectionsHeap    = mib
	reprobeQueue       = 3
	retryJitter        = 0.2
	jitterSides        = 2
)

var errConnectionClosed = errors.New("nats connection closed outside its stop")

type phaseLog interface {
	transition(next lifecycleState, reason string)
}

type connUnit struct {
	options     *natsjs.ConnOptions
	apiPrefix   natsjs.APIPrefix
	phases      phaseLog
	logger      *slog.Logger
	clock       wallClock
	conn        *natsjs.Conn
	stopping    chan struct{}
	claimed     atomic.Bool
	reprobe     chan *natsjs.Link
	cancelProbe context.CancelFunc
	sup         unitSupervisor
	retryFirst  time.Duration
}

func connLayer(cfg *natsConfig, phases phaseLog, logger *slog.Logger) (layer, *connUnit) {
	connector := newConnUnit(cfg, phases, logger)
	unitLayer := connector.asLayer()
	return unitLayer, connector
}

func newConnUnit(cfg *natsConfig, phases phaseLog, logger *slog.Logger) *connUnit {
	reprobe := make(chan *natsjs.Link, reprobeQueue)
	options := cfg.connOptions(logger)
	options.Reprobe = reprobe
	return &connUnit{
		options:    options,
		apiPrefix:  cfg.APIPrefix,
		phases:     phases,
		logger:     logger,
		clock:      clock.System{},
		reprobe:    reprobe,
		retryFirst: natsjs.RetryFirst,
	}
}

func (u *connUnit) asLayer() layer {
	return layer{
		name: layerConn,
		unit: u,
		components: []string{
			componentConn,
			componentWriteProbe,
		},
		stopBudget:    connCloseBudget,
		sample:        u.sample,
		ready:         u.probesClean,
		contributions: connContributions(),
	}
}

func connContributions(heldWriteBuffers ...int64) []contribution {
	return []contribution{
		{
			name:  "nats connections",
			bytes: connectionsHeap + lo.Sum(heldWriteBuffers),
		},
	}
}

func (u *connUnit) start(ctx context.Context, sup unitSupervisor) error {
	u.phases.transition(stateConnecting, reasonDialing)
	conn, err := u.dial(ctx)
	if err != nil {
		return &stageError{
			stage: stageConnDial,
			err:   err,
		}
	}
	if err := requireAuth(ctx, conn, u.options); err != nil {
		return &stageError{
			stage: stageConnDial,
			err:   cmp.Or(ctx.Err(), err),
		}
	}
	probeCtx := u.attach(ctx, conn, sup)
	if err := u.probeAll(ctx); err != nil {
		return err
	}
	sup.spawn(componentConn, u.watch)
	sup.spawn(componentWriteProbe, u.guardWrites(probeCtx))
	return nil
}

func (u *connUnit) attach(ctx context.Context, conn *natsjs.Conn, sup unitSupervisor) context.Context {
	u.conn = conn
	u.stopping = make(chan struct{})
	probeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	u.cancelProbe = cancel
	u.sup = sup
	return probeCtx
}

func (u *connUnit) guardWrites(probeCtx context.Context) func() error {
	guard := &natsjs.WriteGuard{
		Period:     natsjs.ProbePeriod,
		RetryFirst: u.retryFirst,
		Reprobe:    u.reprobe,
		Probe:      u.guardLink,
		Connected:  (*natsjs.Link).Connected,
		Jitter:     jitter,
	}
	return func() error {
		guard.Run(probeCtx, u.conn.Links())
		return nil
	}
}

func jitter(delay time.Duration) time.Duration {
	offset := rand.Float64()*jitterSides - 1 //nolint:gosec // G404: retry jitter is not a secret
	return delay + time.Duration(offset*retryJitter*float64(delay))
}

func (u *connUnit) sample(_ context.Context, sample *selfalert.Sample) {
	sample.WriteNotDenied = u.writesOpen()
	sample.WriteProbeStale = slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.UnresolvedStreak.Load() >= natsjs.StaleStreak
	})
}

func (u *connUnit) writesOpen() bool {
	return slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.WriteNotDenied.Load() > 0
	})
}

func (u *connUnit) probesAnswered() bool {
	return !slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.UnresolvedStreak.Load() > 0
	})
}

func (u *connUnit) probesClean() bool {
	return !u.writesOpen() && u.probesAnswered()
}

func (u *connUnit) watch() error {
	closed := u.awaitClose()
	if closed == nil {
		return nil
	}
	select {
	case <-u.stopping:
		return nil
	default:
	}
	if !u.claimed.CompareAndSwap(false, true) {
		<-u.stopping
		return nil
	}
	return closedCause(closed)
}

func (u *connUnit) awaitClose() *natsjs.Link {
	select {
	case <-u.stopping:
		return nil
	case <-u.conn.Publish.Closed:
		return u.conn.Publish
	case <-u.conn.Feed.Closed:
		return u.conn.Feed
	case <-u.conn.Control.Closed:
		return u.conn.Control
	}
}

func (u *connUnit) closedBefore() *natsjs.Link {
	for _, link := range []*natsjs.Link{u.conn.Publish, u.conn.Feed, u.conn.Control} {
		if link.NATS.IsClosed() {
			return link
		}
	}
	return nil
}

func (u *connUnit) claimClosedBefore() *natsjs.Link {
	closed := u.closedBefore()
	if closed == nil || !u.claimed.CompareAndSwap(false, true) {
		return nil
	}
	return closed
}

func (u *connUnit) stop(ctx context.Context) error {
	if u.conn == nil {
		return nil
	}
	u.cancelProbe()
	_, probeErr := u.sup.wait(ctx, componentWriteProbe)
	closed := u.claimClosedBefore()
	close(u.stopping)
	err := errors.Join(probeErr, u.conn.Close(ctx))
	if closed == nil {
		return err
	}
	return errors.Join(closedCause(closed), err)
}

func (u *connUnit) conns() *natsjs.Conn {
	return u.conn
}

func (u *connUnit) sever(ctx context.Context) error {
	closed := u.claimClosedBefore()
	u.claimed.Store(true)
	err := u.conn.Close(ctx)
	if closed == nil {
		return err
	}
	return errors.Join(closedCause(closed), err)
}

func (u *connUnit) dial(ctx context.Context) (*natsjs.Conn, error) {
	wait := newDialWait(u.clock.Now())
	for {
		conn, err := u.attempt(ctx)
		if err == nil {
			return conn, nil
		}
		if err := u.awaitRetry(ctx, wait, err); err != nil {
			return nil, err
		}
	}
}

func (u *connUnit) attempt(ctx context.Context) (*natsjs.Conn, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, dialBudget(u.options))
	defer cancel()
	return natsjs.Dial(attemptCtx, u.options)
}

func dialBudget(options *natsjs.ConnOptions) time.Duration {
	return connectionsPerDial * options.ConnectTimeout * time.Duration(len(options.URLs))
}

func (u *connUnit) awaitRetry(ctx context.Context, wait *dialWait, err error) error {
	reason, unreachable := natsjs.Unreachable(err)
	if !unreachable {
		return err
	}
	u.warnOnce(ctx, wait, reason, err)
	retryNow, passErr := u.passIfDue(ctx, wait)
	if passErr != nil {
		return passErr
	}
	wait.remind(ctx, u.logger, u.clock.Now())
	if retryNow {
		return nil
	}
	return pause(ctx, dialPause)
}

func (u *connUnit) passIfDue(ctx context.Context, wait *dialWait) (bool, error) {
	if u.clock.Now().Before(wait.nextPass) {
		return false, nil
	}
	failures, err := natsjs.DialEach(ctx, u.options)
	if err != nil {
		return false, err
	}
	wait.passed(u.clock.Now(), failures)
	if refused, found := lo.Find(failures, notWaitable); found {
		return false, fmt.Errorf("nats %s: %w", refused.Host, refused.Err)
	}
	return len(failures) < len(u.options.URLs), nil
}

func (u *connUnit) warnOnce(
	ctx context.Context,
	wait *dialWait,
	reason natsjs.DialReason,
	err error,
) {
	wait.current = reason
	wait.lastError = err
	if wait.warned[reason] {
		return
	}
	wait.warned[reason] = true
	u.logger.WarnContext(ctx, eventNATSUnreachable, "reason", string(reason), "last_error", err)
}

func closedCause(link *natsjs.Link) error {
	cause := link.NATS.LastError()
	if cause == nil {
		return fmt.Errorf("%w: %s", errConnectionClosed, link.NATS.Opts.Name)
	}
	return fmt.Errorf("%w: %s: %w", errConnectionClosed, link.NATS.Opts.Name, cause)
}

func notWaitable(failure natsjs.URLFailure) bool {
	return !failure.Waitable()
}

type dialWait struct {
	reminder
	warned    map[natsjs.DialReason]bool
	current   natsjs.DialReason
	lastError error
	nextPass  time.Time
	perURL    []natsjs.URLFailure
}

func newDialWait(now time.Time) *dialWait {
	wait := &dialWait{
		warned:   map[natsjs.DialReason]bool{},
		nextPass: now,
	}
	wait.reminder = reminder{
		state:  stateConnecting,
		level:  slog.LevelWarn,
		began:  now,
		next:   now.Add(waitReportPeriod),
		detail: wait.details,
	}
	return wait
}

func (w *dialWait) passed(now time.Time, failures []natsjs.URLFailure) {
	w.nextPass = now.Add(waitReportPeriod)
	w.perURL = failures
}

func (w *dialWait) details() []any {
	return []any{
		"reason", string(w.current),
		"last_error", w.lastError,
		"seen_reasons", slices.Sorted(maps.Keys(w.warned)),
		"per_url", lo.Map(w.perURL, urlEntry),
	}
}

type reminder struct {
	state  lifecycleState
	level  slog.Level
	began  time.Time
	next   time.Time
	detail func() []any
}

func (r *reminder) remind(ctx context.Context, logger *slog.Logger, now time.Time) {
	if now.Before(r.next) {
		return
	}
	r.next = now.Add(waitReportPeriod)
	attrs := append([]any{
		"state", string(r.state),
		slog.Float64("elapsed_seconds", now.Sub(r.began).Seconds()),
	}, r.detail()...)
	logger.Log(ctx, r.level, eventStillWaiting, attrs...)
}

func pause(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func urlEntry(failure natsjs.URLFailure, _ int) map[string]string {
	return map[string]string{
		"host":   failure.Host,
		"reason": string(failure.Reason),
	}
}
