package natsunit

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

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
	"github.com/DmytroLysenko1/faultline/pkg/size"
)

type timeSource interface {
	Now() time.Time
}

const (
	layerConn           = "conn"
	componentConn       = "conn"
	componentWriteProbe = "write_probe"

	EventUnreachable = "nats.unreachable"

	dialPause       = 2 * time.Second
	connectionsHeap = size.MiB
	reprobeQueue    = 3
	retryJitter     = 0.2
	jitterSides     = 2
	probeEndsWithin = 100 * time.Millisecond
)

var (
	errConnectionClosed = errors.New("nats connection closed outside its stop")
)

type ConnConfig struct {
	NATS           natsjs.ConnSettings
	InboxPrefixEnv string
	Clock          timeSource
	Role           string
	Logger         *slog.Logger
}

type Conns struct {
	settings       natsjs.ConnSettings
	inboxPrefixEnv string
	role           string
	writes         largestWritePerLink
	guards         func(natsjs.ProbeScope) []natsjs.ProbeTarget
	phases         rolestack.PhaseLog
	logger         *slog.Logger
	clock          timeSource
	conn           *natsjs.Conn
	stopping       chan struct{}
	claimed        atomic.Bool
	heardAt        atomic.Pointer[time.Time]
	reprobe        chan *natsjs.Link
	cancelProbe    context.CancelFunc
	sup            rolestack.Supervisor
}

func ConnLayer(config *ConnConfig, phases rolestack.PhaseLog) (rolestack.Layer, *Conns, error) {
	duties, err := rights.RoleDuties(config.Role)
	if err != nil {
		return rolestack.Layer{}, nil, err
	}
	guards, err := rights.RoleGuards(config.Role)
	if err != nil {
		return rolestack.Layer{}, nil, err
	}
	connector := newConns(config, duties, guards, phases)
	unitLayer := connector.asLayer()
	return unitLayer, connector, nil
}

func newConns(
	config *ConnConfig,
	duties rights.Duties,
	guards func(natsjs.ProbeScope) []natsjs.ProbeTarget,
	phases rolestack.PhaseLog,
) *Conns {
	reprobe := make(chan *natsjs.Link, reprobeQueue)
	return &Conns{
		settings:       config.NATS.WithLogger(config.Logger).WithReprobe(reprobe),
		inboxPrefixEnv: config.InboxPrefixEnv,
		role:           config.Role,
		writes:         largestPerLink(writesOf(duties)),
		guards:         guards,
		phases:         phases,
		logger:         config.Logger,
		clock:          config.Clock,
		reprobe:        reprobe,
	}
}

func (u *Conns) asLayer() rolestack.Layer {
	return rolestack.Layer{
		Name: layerConn,
		Unit: u,
		Components: []string{
			componentConn,
			componentWriteProbe,
		},
		StopBudget:    natsjs.CloseBudget,
		Alerts:        selfalert.WriteRules(),
		Sample:        u.sample,
		Ready:         u.ready,
		Contributions: u.contributions,
		Rules:         natsexit.Rules(u.inboxPrefixEnv),
	}
}

func (u *Conns) contributions() []membudget.Contribution {
	return []membudget.Contribution{
		{
			Name:  "nats connections",
			Bytes: connectionsHeap + u.writeBuffers(),
		},
	}
}

func (u *Conns) writeBuffers() int64 {
	var total int64
	for _, message := range u.writes {
		total += natsjs.WriteBufferBytes(message)
	}
	return total
}

func (u *Conns) Start(ctx context.Context, sup rolestack.Supervisor) error {
	u.phases.Transition(rolestack.StateConnecting, rolestack.ReasonDialing)
	conn, err := u.dial(ctx)
	if err != nil {
		return &rolestack.StageError{
			Stage: natsexit.StageDial,
			Err:   err,
		}
	}
	probeCtx := u.attach(ctx, conn, sup)
	if step, err := natsjs.Admit(ctx, conn, u.settings, u.guards, conn.Links()); err != nil {
		return &rolestack.StageError{
			Stage: natsexit.Stage(step),
			Err:   err,
		}
	}
	sup.Spawn(componentConn, u.watch)
	sup.Spawn(componentWriteProbe, u.guardWrites(probeCtx))
	return nil
}

func (u *Conns) attach(ctx context.Context, conn *natsjs.Conn, sup rolestack.Supervisor) context.Context {
	u.conn = conn
	u.stopping = make(chan struct{})
	probeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	u.cancelProbe = cancel
	u.sup = sup
	return probeCtx
}

func (u *Conns) guardWrites(probeCtx context.Context) func() error {
	guard := &natsjs.WriteGuard{
		Period:     natsjs.ProbePeriod,
		RetryFirst: natsjs.RetryFirst,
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

func (u *Conns) guardLink(ctx context.Context, link *natsjs.Link) {
	outcome, found := natsexit.GuardOutcome(natsjs.CheckDenied(ctx, link, u.guards), u.inboxPrefixEnv)
	if !found {
		return
	}
	rolestack.Report(ctx, u.logger, &outcome)
}

func (u *Conns) sample(_ context.Context, sample *selfalert.Sample) {
	answered, open, stale := u.writesProven(sample.Now), u.writesOpen(), u.probesStale()
	if answered || stale {
		sample.Writes = &selfalert.Writes{
			ProbeStale: stale,
		}
	}
	if answered || open {
		sample.WriteRights = &selfalert.WriteRights{
			NotDenied: open,
		}
	}
}

func (u *Conns) answered(at time.Time) {
	u.heardAt.Store(&at)
}

func (u *Conns) heard(now time.Time) bool {
	last := u.heardAt.Load()
	return last != nil && tail.Fresh(now, *last)
}

func (u *Conns) writesProven(now time.Time) bool {
	return u.heard(now) && u.probesAnswered()
}

func (u *Conns) probesStale() bool {
	return slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.UnresolvedStreak.Load() >= natsjs.StaleStreak
	})
}

func (u *Conns) writesOpen() bool {
	return slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.WriteNotDenied.Load() > 0
	})
}

func (u *Conns) probesAnswered() bool {
	return !slices.ContainsFunc(u.conn.Links(), func(link *natsjs.Link) bool {
		return link.UnresolvedStreak.Load() > 0
	})
}

func (u *Conns) ready() bool {
	return !u.writesOpen() && u.probesAnswered()
}

func (u *Conns) watch() error {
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

func (u *Conns) awaitClose() *natsjs.Link {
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

func (u *Conns) closedBefore() *natsjs.Link {
	for _, link := range []*natsjs.Link{u.conn.Publish, u.conn.Feed, u.conn.Control} {
		if link.IsClosed() {
			return link
		}
	}
	return nil
}

func (u *Conns) claimClosedBefore() *natsjs.Link {
	closed := u.closedBefore()
	if closed == nil || !u.claimed.CompareAndSwap(false, true) {
		return nil
	}
	return closed
}

func (u *Conns) Stop(ctx context.Context) error {
	if u.conn == nil {
		return nil
	}
	u.cancelProbe()
	probeErr := u.awaitProbe(ctx, probeEndsWithin)
	closed := u.claimClosedBefore()
	close(u.stopping)
	closeErr := u.close(ctx)
	err := errors.Join(cmp.Or(probeErr, u.awaitProbe(ctx, natsjs.CloseBudget)), closeErr)
	if closed == nil {
		return err
	}
	return errors.Join(closedCause(closed), err)
}

func (u *Conns) awaitProbe(ctx context.Context, within time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	_, err := u.sup.Wait(ctx, componentWriteProbe)
	return err
}

func (u *Conns) close(ctx context.Context) error {
	return natsexit.WarnCut(ctx, u.logger, u.conn.Close(ctx))
}

func (u *Conns) Conn() *natsjs.Conn {
	return u.conn
}

func (u *Conns) Sever(ctx context.Context) error {
	closed := u.claimClosedBefore()
	u.claimed.Store(true)
	err := u.close(ctx)
	if closed == nil {
		return err
	}
	return errors.Join(closedCause(closed), err)
}

func (u *Conns) dial(ctx context.Context) (*natsjs.Conn, error) {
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

func (u *Conns) attempt(ctx context.Context) (*natsjs.Conn, error) {
	return natsjs.Dial(ctx, u.settings)
}

func (u *Conns) awaitRetry(ctx context.Context, wait *dialWait, err error) error {
	reason, unreachable := natsjs.Unreachable(err)
	if !unreachable {
		return err
	}
	u.warnOnce(ctx, wait, reason, err)
	retryNow, passErr := u.passIfDue(ctx, wait)
	if passErr != nil {
		return passErr
	}
	wait.Remind(ctx, u.logger, u.clock.Now())
	if retryNow {
		return nil
	}
	return retry.Sleep(ctx, dialPause)
}

func (u *Conns) passIfDue(ctx context.Context, wait *dialWait) (bool, error) {
	if u.clock.Now().Before(wait.nextPass) {
		return false, nil
	}
	report, err := natsjs.DialEach(ctx, u.settings)
	if err != nil {
		return false, err
	}
	wait.passed(u.clock.Now(), report.Failures)
	if refused, found := lo.Find(report.Failures, notWaitable); found {
		return false, fmt.Errorf("nats %s: %w", refused.Host, refused.Err)
	}
	return report.Reached, nil
}

func (u *Conns) warnOnce(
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
	u.logger.WarnContext(ctx, EventUnreachable, "reason", string(reason), "last_error", err)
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
	rolestack.Reminder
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
	wait.Reminder = rolestack.NewReminder(rolestack.StateConnecting, slog.LevelWarn, now, wait.details)
	return wait
}

func (w *dialWait) passed(now time.Time, failures []natsjs.URLFailure) {
	w.nextPass = now.Add(rolestack.WaitReportPeriod)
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

func urlEntry(failure natsjs.URLFailure, _ int) map[string]string {
	return map[string]string{
		"host":   failure.Host,
		"reason": string(failure.Reason),
	}
}
