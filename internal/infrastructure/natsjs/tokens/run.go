package tokens

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/retry"
)

const (
	massRevokeFloor   = 16
	massRevokeDivisor = 2
	slowRereadDivisor = 2
	checkLogInterval  = 10 * time.Second
	reasonUnavailable = "unavailable"
	reasonSlowReread  = "slow_reread"
)

type epoch struct {
	covered bucketState
	next    time.Time
}

func (e *epoch) replacedBy(state bucketState) bool {
	return !e.covered.Created.IsZero() && !state.Created.Equal(e.covered.Created)
}

type failureCounter struct {
	target  error
	reason  string
	counter func(*counters) *atomic.Uint64
}

type checkLog struct {
	next       map[string]time.Time
	suppressed map[string]uint64
}

func newCheckLog() checkLog {
	return checkLog{
		next:       map[string]time.Time{},
		suppressed: map[string]uint64{},
	}
}

func (l *checkLog) admit(reason string, now time.Time) (uint64, bool) {
	if now.Before(l.next[reason]) {
		l.suppressed[reason]++
		return 0, false
	}
	suppressed := l.suppressed[reason]
	l.next[reason] = now.Add(checkLogInterval)
	l.suppressed[reason] = 0
	return suppressed, true
}

func (l *checkLog) drain() []any {
	reasons := slices.Sorted(maps.Keys(l.suppressed))
	suppressed := lo.FilterMap(reasons, func(reason string, _ int) (any, bool) {
		return slog.Uint64(reason, l.suppressed[reason]), l.suppressed[reason] > 0
	})
	clear(l.suppressed)
	return suppressed
}

var failureCounters = []failureCounter{
	{
		target: natsjs.ErrNoLeader,
		reason: "leaderless",
		counter: func(c *counters) *atomic.Uint64 {
			return &c.leaderlessChecks
		},
	},
	{
		target: natsjs.ErrNoQuorum,
		reason: "quorumless",
		counter: func(c *counters) *atomic.Uint64 {
			return &c.quorumlessChecks
		},
	},
	{
		target: ErrBucketDrift,
		reason: "drifted",
		counter: func(c *counters) *atomic.Uint64 {
			return &c.driftedChecks
		},
	},
}

func (d *Directory) Run(ctx context.Context) error {
	if !d.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	for retry.Sleep(ctx, d.epoch.next.Sub(d.clock.Now())) == nil {
		d.epoch.next = d.check(ctx)
	}
	return nil
}

func (d *Directory) load(ctx context.Context) error {
	sent := d.clock.Now()
	entries, err := d.reread(ctx)
	if err != nil {
		return err
	}
	d.stats.stateReadAt.Store(&sent)
	d.publish(&entries, sent)
	d.logger.Info("tokens.bucket_epoch", "created", entries.State.Created, "last_sequence", entries.State.LastSeq)
	d.epoch.next = sent.Add(d.options.ReloadInterval)
	if len(entries.Invalid) > 0 && len(entries.Invalid) >= len(entries.Grants) {
		d.logger.Error("tokens.mostly_invalid_entries", "invalid", len(entries.Invalid), "grants", len(entries.Grants))
	}
	return nil
}

func (d *Directory) noteDifferences(verdict *configVerdict) {
	if notes := verdict.notes(); len(notes) > 0 {
		d.logger.Warn("tokens.bucket_config_differs", "fields", notes)
	}
}

func (d *Directory) check(ctx context.Context) time.Time {
	sent := d.clock.Now()
	d.stats.checks.Add(1)
	state, err := d.readState(ctx, sent)
	if err != nil {
		d.failed(ctx, err)
		return d.retryAt()
	}
	if d.regressedAt(state, sent) {
		return d.retryAt()
	}
	if d.epoch.covered.equal(state) {
		d.refresh(sent)
		return sent.Add(d.options.ReloadInterval)
	}
	return d.renew(ctx, sent)
}

func (d *Directory) renew(ctx context.Context, sent time.Time) time.Time {
	entries, err := d.reread(ctx)
	if err != nil {
		d.failedReread(ctx, err)
		return d.retryAt()
	}
	if d.regressedAt(entries.State, sent) {
		return d.retryAt()
	}
	d.publish(&entries, sent)
	return sent.Add(d.options.ReloadInterval)
}

func (d *Directory) readState(ctx context.Context, asked time.Time) (bucketState, error) {
	checkCtx, cancel := context.WithTimeout(ctx, d.options.CheckTime)
	defer cancel()
	state, verdict, err := d.state(checkCtx)
	if err != nil {
		return bucketState{}, err
	}
	return state, d.accept(&verdict, asked)
}

func (d *Directory) reread(ctx context.Context) (bucketEntries, error) {
	rereadCtx, cancel := context.WithTimeout(ctx, d.options.RereadTime)
	defer cancel()
	started := d.clock.Now()
	entries, verdict, err := d.entries(rereadCtx)
	d.timeReread(started)
	if err != nil {
		if d.failsStart(err) {
			d.noteDifferences(&verdict)
		}
		return bucketEntries{}, err
	}
	if d.epoch.covered.Created.IsZero() {
		d.noteDifferences(&verdict)
	}
	return entries, d.accept(&verdict, started)
}

func (d *Directory) timeReread(started time.Time) {
	now := d.clock.Now()
	took := now.Sub(started)
	d.stats.rereadDuration.Store(int64(took))
	if took > d.options.RereadTime/slowRereadDivisor {
		d.warnSlowReread(took, now)
	}
}

func (d *Directory) warnSlowReread(took time.Duration, now time.Time) {
	suppressed, admitted := d.checks.admit(reasonSlowReread, now)
	if !admitted {
		return
	}
	d.logger.Warn("tokens.slow_reread",
		"took_seconds", took.Seconds(),
		"budget_seconds", d.options.RereadTime.Seconds(),
		"suppressed", suppressed,
	)
}

func (d *Directory) accept(verdict *configVerdict, asked time.Time) error {
	d.stats.revokeBlocked.Store(verdict.irreversible())
	refusal := refuseDrift(verdict)
	if d.driftBegan(verdict) && !d.failsStart(refusal) {
		d.logger.Error("tokens.bucket_drift", "fields", verdict.notes())
	}
	d.stats.configReadAt.Store(&asked)
	return refusal
}

func (d *Directory) driftBegan(verdict *configVerdict) bool {
	drifted := verdict.drifted()
	return d.stats.configDrift.Swap(drifted) != drifted && drifted
}

func (d *Directory) failsStart(err error) bool {
	return err != nil && !WaitsFor(err) && d.current.Load().checkedAt.IsZero()
}

func (d *Directory) failed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	d.stats.checkFailures.Add(1)
	reason := reasonUnavailable
	for _, rule := range failureCounters {
		if errors.Is(err, rule.target) {
			rule.counter(&d.stats).Add(1)
			reason = rule.reason
		}
	}
	d.warnFailed(reason, err)
}

func (d *Directory) warnFailed(reason string, err error) {
	suppressed, admitted := d.checks.admit(reason, d.clock.Now())
	if !admitted {
		return
	}
	d.logger.Warn("tokens.check_failed", "reason", reason, "suppressed", suppressed, "error", err)
}

func (d *Directory) failedReread(ctx context.Context, err error) {
	if ctx.Err() == nil {
		d.stats.rereadFailures.Add(1)
	}
	d.failed(ctx, err)
}

func (d *Directory) regressedAt(state bucketState, asked time.Time) bool {
	d.followEpoch(state)
	regressed := d.regressedBy(state)
	d.stats.stateReadAt.Store(&asked)
	return regressed
}

func (d *Directory) followEpoch(state bucketState) {
	if !d.epoch.replacedBy(state) {
		return
	}
	d.stats.epochChanges.Add(1)
	d.logger.Error("tokens.bucket_epoch_changed", "was", d.epoch.covered.Created, "now", state.Created)
	d.epoch.covered = bucketState{}
	d.stats.regressed.Store(false)
}

func (d *Directory) regressedBy(state bucketState) bool {
	if rolledBack(state, d.epoch.covered) && d.stats.regressed.CompareAndSwap(false, true) {
		d.logger.Error("tokens.sequence_regressed",
			"last_seq", state.LastSeq,
			"covered_last_seq", d.epoch.covered.LastSeq,
		)
	}
	if !d.stats.regressed.Load() {
		return false
	}
	d.stats.regressedChecks.Add(1)
	d.stats.checkFailures.Add(1)
	return true
}

func (d *Directory) refresh(sent time.Time) {
	d.current.Store(&snapshot{
		grants:    d.current.Load().grants,
		checkedAt: sent,
	})
	d.reportRecovery()
}

func (d *Directory) reportRecovery() {
	suppressed := d.checks.drain()
	if len(suppressed) == 0 {
		return
	}
	d.logger.Info("tokens.check_recovered", slog.Group("suppressed", suppressed...))
}

func (d *Directory) publish(entries *bucketEntries, sent time.Time) {
	d.reportMassRevoke(entries)
	d.current.Store(&snapshot{
		grants:    entries.Grants,
		checkedAt: sent,
	})
	d.epoch.covered = entries.State
	d.stats.rereads.Add(1)
	d.stats.lastSequence.Store(entries.State.LastSeq)
	d.reportInvalidEntries(entries.Invalid)
	d.reportRecovery()
}

func (d *Directory) reportInvalidEntries(invalid []string) {
	count := uint64(len(invalid))
	previous := d.stats.invalidEntries.Swap(count)
	if previous == count {
		return
	}
	d.logger.Warn("tokens.invalid_entries_changed", "was", previous, "invalid", count, "entries", namedEntries(invalid))
}

func (d *Directory) reportMassRevoke(entries *bucketEntries) {
	previous := d.current.Load().grants
	vanished := 0
	for id := range previous {
		if _, kept := entries.Grants[id]; !kept {
			vanished++
		}
	}
	if len(previous) == 0 || !massive(vanished, len(previous), entries.State.Msgs) {
		return
	}
	d.stats.massRevokes.Add(1)
	d.logger.Error("tokens.mass_revoke", "vanished", vanished, "of", len(previous))
}

func (d *Directory) retryAt() time.Time {
	return d.clock.Now().Add(d.options.RetryEvery)
}

func massive(vanished, previous int, messages uint64) bool {
	return (messages == 0 && vanished > 1) || vanished > max(massRevokeFloor, previous/massRevokeDivisor)
}

func rolledBack(state, covered bucketState) bool {
	if covered.Created.IsZero() {
		return false
	}
	if state.LastSeq < covered.LastSeq || state.FirstSeq < covered.FirstSeq {
		return true
	}
	return state.Msgs > covered.Msgs && state.Msgs-covered.Msgs > state.LastSeq-covered.LastSeq
}
