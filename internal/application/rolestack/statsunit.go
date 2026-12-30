package rolestack

import (
	"cmp"
	"context"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

const (
	EventPipelineStats = "pipeline.stats"
	finalReportBudget  = 100 * time.Millisecond
	componentStats     = "stats"
	ReportInterval     = 30 * time.Second
	RefreshAhead       = 6 * time.Second
	refreshShare       = 2
	reporterWait       = 100 * time.Millisecond
	layerStats         = "stats"
)

type statsConfig struct {
	Layers   func() []Layer
	Served   func() bool
	Clock    timeSource
	Logger   *slog.Logger
	Interval time.Duration
}

type statsUnit struct {
	layers   func() []Layer
	served   func() bool
	alerts   *selfalert.Evaluator
	clock    timeSource
	logger   *slog.Logger
	interval time.Duration
	sup      Supervisor
	halt     context.CancelFunc
	abandon  context.CancelFunc
}

func statsLayer(config statsConfig) Layer {
	return Layer{
		Name: layerStats,
		Unit: &statsUnit{
			layers:   config.Layers,
			served:   config.Served,
			clock:    config.Clock,
			logger:   config.Logger,
			interval: cmp.Or(config.Interval, ReportInterval),
		},
		Components: []string{componentStats},
		StopBudget: reporterWait + finalReportBudget,
	}
}

func (s *Stack) StatsLayer() Layer {
	return statsLayer(statsConfig{
		Layers:   s.currentLayers,
		Served:   s.Life.Served,
		Clock:    s.Clock,
		Logger:   s.Logger,
		Interval: s.StatsInterval,
	})
}

func alertRules(layers []Layer) []selfalert.Rule {
	var rules []selfalert.Rule
	for index := range layers {
		rules = append(rules, layers[index].Alerts...)
	}
	return rules
}

func (u *statsUnit) Start(ctx context.Context, sup Supervisor) error {
	u.alerts = selfalert.NewEvaluator(alertRules(u.layers()))
	reportCtx, abandon := context.WithCancel(context.WithoutCancel(ctx))
	halted, halt := context.WithCancel(reportCtx)
	u.sup = sup
	u.halt = halt
	u.abandon = abandon
	sup.Spawn(componentStats, func() error {
		u.run(reportCtx, halted.Done())
		return nil
	})
	return nil
}

func (u *statsUnit) run(ctx context.Context, halted <-chan struct{}) {
	ticker := time.NewTicker(u.interval)
	defer ticker.Stop()
	refresh := time.NewTimer(u.untilRefresh())
	defer refresh.Stop()
	for {
		select {
		case <-halted:
			return
		case <-refresh.C:
			u.refresh()
		case <-ticker.C:
			u.rearm(refresh)
			u.tick(ctx)
		}
	}
}

func (u *statsUnit) rearm(refresh *time.Timer) {
	if missed := refresh.Reset(u.untilRefresh()); missed {
		u.refresh()
	}
}

func (u *statsUnit) untilRefresh() time.Duration {
	return u.interval - min(RefreshAhead, u.interval/refreshShare)
}

func (u *statsUnit) refresh() {
	if !u.served() {
		return
	}
	layers := u.layers()
	for index := range layers {
		if ask := layers[index].Refresh; ask != nil {
			ask()
		}
	}
}

func (u *statsUnit) tick(ctx context.Context) {
	if !u.served() {
		return
	}
	sample := selfalert.Sample{
		Now: u.clock.Now(),
	}
	if !u.filled(ctx, &sample) {
		return
	}
	logTransitions(ctx, u.logger, u.alerts.Evaluate(&sample))
	u.report(ctx, false)
}

func (u *statsUnit) Stop(ctx context.Context) error {
	if u.halt == nil {
		return nil
	}
	u.halt()
	exited, err := u.awaitReporter(ctx)
	u.abandon()
	if !exited {
		return err
	}
	if u.served() {
		u.report(ctx, true)
	}
	return err
}

func (u *statsUnit) awaitReporter(ctx context.Context) (bool, error) {
	waitCtx, cancel := context.WithTimeout(ctx, reporterWait)
	defer cancel()
	return ctxtime.AwaitExited(waitCtx, u.sup, componentStats)
}

func (u *statsUnit) filled(ctx context.Context, sample *selfalert.Sample) bool {
	layers := u.layers()
	for index := range layers {
		if fill := layers[index].Sample; fill != nil {
			fill(ctx, sample)
		}
		if ctx.Err() != nil {
			return false
		}
	}
	return true
}

func (u *statsUnit) report(ctx context.Context, final bool) {
	groups, whole := u.groups(ctx)
	if !whole && !final {
		return
	}
	attrs := []slog.Attr{slog.Bool("final", final)}
	if !whole {
		attrs = append(attrs, slog.Bool("incomplete", true))
	}
	attrs = append(attrs, groups...)
	attrs = append(attrs, alertsGroup(u.alerts.Alerts()))
	u.logger.LogAttrs(ctx, slog.LevelInfo, EventPipelineStats, attrs...)
}

func (u *statsUnit) groups(ctx context.Context) ([]slog.Attr, bool) {
	var collected []slog.Attr
	layers := u.layers()
	for index := range layers {
		if ctx.Err() != nil {
			return collected, false
		}
		if groups := layers[index].StatsGroups; groups != nil {
			collected = append(collected, groups(ctx)...)
		}
	}
	return collected, true
}
