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
	statsInterval      = 30 * time.Second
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
	cancel   context.CancelFunc
}

func statsLayer(config statsConfig) Layer {
	return Layer{
		Name: layerStats,
		Unit: &statsUnit{
			layers:   config.Layers,
			served:   config.Served,
			clock:    config.Clock,
			logger:   config.Logger,
			interval: cmp.Or(config.Interval, statsInterval),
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

func mergedThresholds(layers []Layer) selfalert.Thresholds {
	var merged selfalert.Thresholds
	for index := range layers {
		merged = merged.Merge(layers[index].Thresholds)
	}
	return merged
}

func (u *statsUnit) Start(ctx context.Context, sup Supervisor) error {
	u.alerts = selfalert.NewEvaluator(mergedThresholds(u.layers()))
	reportCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	u.sup = sup
	u.cancel = cancel
	sup.Spawn(componentStats, func() error {
		return u.run(reportCtx)
	})
	return nil
}

func (u *statsUnit) run(ctx context.Context) error {
	ticker := time.NewTicker(u.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			u.tick(ctx)
		}
	}
}

func (u *statsUnit) tick(ctx context.Context) {
	if !u.served() {
		return
	}
	u.evaluate(ctx)
	if ctx.Err() != nil {
		return
	}
	u.report(ctx, false)
}

func (u *statsUnit) Stop(ctx context.Context) error {
	if u.cancel == nil {
		return nil
	}
	u.cancel()
	exited, err := u.awaitReporter(ctx)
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

func (u *statsUnit) evaluate(ctx context.Context) {
	sample := selfalert.Sample{
		Now: u.clock.Now(),
	}
	layers := u.layers()
	for index := range layers {
		if ctx.Err() != nil {
			return
		}
		fill := layers[index].Sample
		if fill == nil {
			continue
		}
		fill(ctx, &sample)
	}
	logTransitions(ctx, u.logger, u.alerts.Evaluate(&sample))
}

func (u *statsUnit) report(ctx context.Context, final bool) {
	attrs := []slog.Attr{slog.Bool("final", final)}
	layers := u.layers()
	for index := range layers {
		if ctx.Err() != nil {
			return
		}
		groups := layers[index].StatsGroups
		if groups == nil {
			continue
		}
		attrs = append(attrs, groups(ctx)...)
	}
	attrs = append(attrs, alertsGroup(u.alerts.Alerts()))
	u.logger.LogAttrs(ctx, slog.LevelInfo, EventPipelineStats, attrs...)
}
