package rolestack

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	quietTicks       = 3
	emptyTicks       = 10
	droppedSamples   = 5
	tickSlack        = time.Millisecond
	tickWatermarkLag = 2 * time.Minute
	lagRaiseTicks    = 3
	quickInterval    = 5 * time.Second
)

type runningStats struct {
	stats Layer
	sup   *supervisor
}

func startStats(t *testing.T, logs *logtest.Buffer, served func() bool, hooks ...Layer) runningStats {
	t.Helper()
	return startStatsEvery(t, logs, 0, served, hooks...)
}

func startStatsEvery(
	t *testing.T,
	logs *logtest.Buffer,
	interval time.Duration,
	served func() bool,
	hooks ...Layer,
) runningStats {
	t.Helper()
	_, failStart := context.WithCancelCause(t.Context())
	t.Cleanup(func() {
		failStart(nil)
	})
	sup := newSupervisor(failStart, logtest.Logger(logs))
	role := &Stack{
		Layers: hooks,
	}
	stats := statsLayer(statsConfig{
		Layers:   role.currentLayers,
		Served:   served,
		Clock:    clock.System{},
		Logger:   logtest.Logger(logs),
		Interval: interval,
	})
	if err := stats.Unit.Start(t.Context(), stats.supervisedBy(sup)); err != nil {
		t.Fatalf("start stats: %v", err)
	}
	return runningStats{
		stats: stats,
		sup:   sup,
	}
}

func (r runningStats) Stop(t *testing.T) (time.Duration, error) {
	t.Helper()
	r.sup.stopping(r.stats.Components...)
	ctx, cancel := context.WithTimeout(t.Context(), r.stats.StopBudget)
	defer cancel()
	began := time.Now()
	err := r.stats.Unit.Stop(ctx)
	return time.Since(began), err
}

func alwaysServed() bool {
	return true
}

func neverServed() bool {
	return false
}

func windowsLines(t *testing.T, logs *logtest.Buffer) []string {
	t.Helper()
	var events []string
	for _, message := range logtest.Messages(logs.Records(t)) {
		if strings.HasPrefix(message, "windows.") {
			events = append(events, message)
		}
	}
	return events
}

func seriesLimitLayer() Layer {
	return Layer{
		Name: "a",
		Sample: func(_ context.Context, sample *selfalert.Sample) {
			sample.SeriesLimitReached = true
		},
	}
}

func TestStatsDoesNotReportBeforeServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		var served atomic.Bool
		running := startStats(t, logs, served.Load, seriesLimitLayer())
		time.Sleep(quietTicks*statsInterval + tickSlack)
		synctest.Wait()
		difftest.Assert(t, "lines before serving", []string(nil), logtest.Messages(logs.Records(t)))
		served.Store(true)
		time.Sleep(statsInterval)
		synctest.Wait()
		difftest.Assert(t, "stats lines", 1, len(logs.All(t, EventPipelineStats)))
		difftest.Assert(t, "alert lines", []string{selfalert.SeriesLimitReached}, windowsLines(t, logs))
		served.Store(false)
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func TestTheFinalReportNeedsServing(t *testing.T) {
	tests := []struct {
		Name string
		Args func() bool
		Want []map[string]any
	}{
		{
			Name: "a stack that never served writes no final report",
			Args: neverServed,
			Want: nil,
		},
		{
			Name: "a served stack writes one final report",
			Args: alwaysServed,
			Want: []map[string]any{{
				"final": true,
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				running := startStats(t, logs, tt.Args, seriesLimitLayer())
				if _, err := running.Stop(t); err != nil {
					t.Fatalf("stop: %v", err)
				}
				difftest.Assert(t, "final reports", tt.Want, logtest.Picked(logs.All(t, EventPipelineStats), "final"))
				difftest.Assert(t, "alert lines", []string(nil), windowsLines(t, logs))
			})
		})
	}
}

func TestLayersFillOneSampleForTheAlerts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		first := seriesLimitLayer()
		first.StatsGroups = func(context.Context) []slog.Attr {
			return []slog.Attr{slog.Group("first", slog.Int("value", 1))}
		}
		second := Layer{
			Name: "b",
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.DroppedSamples = droppedSamples
			},
			StatsGroups: func(context.Context) []slog.Attr {
				return []slog.Attr{slog.Group("second", slog.Int("value", 2))}
			},
		}
		running := startStats(t, logs, alwaysServed, first, second)
		time.Sleep(statsInterval + tickSlack)
		synctest.Wait()
		want := []string{selfalert.SeriesLimitReached, selfalert.SketchBudgetExhausted}
		difftest.Assert(t, "alert lines", want, windowsLines(t, logs))
		line := statsLine(t, logs)
		firstAt, secondAt, alertsAt := strings.Index(line, `"first"`), strings.Index(line, `"second"`),
			strings.Index(line, `"alerts"`)
		if firstAt < 0 || firstAt > secondAt || secondAt > alertsAt {
			t.Errorf("groups out of order in %s", line)
		}
		raised := map[string]any{
			selfalert.SeriesLimitReached:    true,
			selfalert.SketchBudgetExhausted: true,
		}
		difftest.Assert(t, "alerts of the first tick", raised, firstAlerts(t, logs, slices.Collect(maps.Keys(raised))))
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func firstAlerts(t *testing.T, logs *logtest.Buffer, events []string) map[string]any {
	t.Helper()
	reports := logs.All(t, EventPipelineStats)
	if len(reports) == 0 {
		t.Fatalf("no stats line:\n%s", logs.String())
	}
	alerts, _ := reports[0]["alerts"].(map[string]any)
	return lo.PickByKeys(alerts, events)
}

func TestTheSampleCarriesTheTimeOfItsTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		behind := Layer{
			Name: "behind",
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.Watermark = time.Now().Add(-tickWatermarkLag)
				sample.WatermarkKnown = true
			},
		}
		running := startStats(t, logs, alwaysServed, behind)
		time.Sleep(lagRaiseTicks*statsInterval + tickSlack)
		synctest.Wait()
		want := []map[string]any{
			{
				"level": logtest.LevelWarn,
				"msg":   selfalert.WatermarkLagHigh,
			},
		}
		difftest.Assert(t, "watermark lines", want, logtest.Picked(logs.All(t, selfalert.WatermarkLagHigh), "level", "msg"))
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func statsLine(t *testing.T, logs *logtest.Buffer) string {
	t.Helper()
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, `"msg":"`+EventPipelineStats+`"`) {
			return line
		}
	}
	t.Fatalf("no stats line:\n%s", logs.String())
	return ""
}

func TestNilHooksAreSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		filled := seriesLimitLayer()
		filled.Name = "c"
		running := startStats(
			t,
			logs,
			alwaysServed,
			Layer{
				Name: "a",
			},
			Layer{
				Name: "b",
			},
			filled,
		)
		time.Sleep(statsInterval + tickSlack)
		synctest.Wait()
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
		difftest.Assert(t, "alert lines", []string{selfalert.SeriesLimitReached}, windowsLines(t, logs))
		want := []string{"alerts", "final", "level", "msg", "time"}
		for _, record := range logs.All(t, EventPipelineStats) {
			difftest.Assert(t, "stats line keys", want, slices.Sorted(maps.Keys(record)))
		}
	})
}

func TestAnEmptySampleRaisesNoAlert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		running := startStats(t, logs, alwaysServed)
		time.Sleep(emptyTicks*statsInterval + tickSlack)
		synctest.Wait()
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
		difftest.Assert(t, "alert lines", []string(nil), windowsLines(t, logs))
		for _, record := range logs.All(t, EventPipelineStats) {
			alerts, _ := record["alerts"].(map[string]any)
			for event, raised := range alerts {
				if raised != false {
					t.Errorf("alert %s raised on an empty sample", event)
				}
			}
		}
	})
}

func TestAStatsUnitThatMissesItsBudgetIsAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		release := make(chan struct{})
		hanging := Layer{
			Name: "hanging",
			StatsGroups: func(context.Context) []slog.Attr {
				<-release
				return nil
			},
		}
		running := startStats(t, logs, alwaysServed, hanging)
		time.Sleep(statsInterval + tickSlack)
		synctest.Wait()
		elapsed, err := running.Stop(t)
		close(release)
		synctest.Wait()
		if !errors.Is(err, ctxtime.ErrStepAbandoned) {
			t.Fatalf("stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
		}
		difftest.Assert(t, "stop elapsed", ExitGrace, elapsed)
		difftest.Assert(t, "final reports", []map[string]any(nil), logtest.Picked(FinalReports(t, logs), "final"))
	})
}

func TestABlockingHookCannotHoldTheFinalReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		blocking := Layer{
			Name: "blocking",
			StatsGroups: func(ctx context.Context) []slog.Attr {
				<-ctx.Done()
				return []slog.Attr{slog.String("blocking", "released")}
			},
		}
		var served atomic.Bool
		running := startStats(t, logs, served.Load, blocking)
		served.Store(true)
		elapsed, err := running.Stop(t)
		if err != nil || elapsed > running.stats.StopBudget {
			t.Fatalf("stop = %v after %v, want nil within %v", err, elapsed, running.stats.StopBudget)
		}
		difftest.Assert(t, "final reports", []map[string]any{{
			"final":    true,
			"blocking": "released",
		}},
			logtest.Picked(FinalReports(t, logs), "final", "blocking"))
	})
}

func TestAnAbandonedReporterCallsNoHookAfterItsStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		release := make(chan struct{})
		var reported atomic.Int32
		hanging := Layer{
			Name: "hanging",
			Sample: func(context.Context, *selfalert.Sample) {
				<-release
			},
			StatsGroups: func(context.Context) []slog.Attr {
				reported.Add(1)
				return nil
			},
		}
		running := startStats(t, logs, alwaysServed, hanging)
		time.Sleep(statsInterval + tickSlack)
		synctest.Wait()
		_, err := running.Stop(t)
		close(release)
		synctest.Wait()
		if !errors.Is(err, ctxtime.ErrStepAbandoned) {
			t.Fatalf("stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
		}
		difftest.Assert(t, "stats lines", []map[string]any(nil), logs.All(t, EventPipelineStats))
		difftest.Assert(t, "statsGroups calls", int32(0), reported.Load())
	})
}

func TestAnUnstartedStatsUnitStopsCleanly(t *testing.T) {
	if err := (&statsUnit{}).Stop(t.Context()); err != nil {
		t.Fatalf("stop = %v, want nil", err)
	}
}

func TestAnAbandonedReporterCallsNoLaterLayersHook(t *testing.T) {
	tests := []struct {
		Name     string
		Blocking func(release <-chan struct{}) Layer
		Counted  func(calls *atomic.Int32) Layer
	}{
		{
			Name: "a sample that returns after the abandon",
			Blocking: func(release <-chan struct{}) Layer {
				return Layer{
					Name: "blocking",
					Sample: func(_ context.Context, sample *selfalert.Sample) {
						<-release
						sample.SeriesLimitReached = true
					},
				}
			},
			Counted: func(calls *atomic.Int32) Layer {
				return Layer{
					Name: "counted",
					Sample: func(context.Context, *selfalert.Sample) {
						calls.Add(1)
					},
				}
			},
		},
		{
			Name: "statsGroups that return after the abandon",
			Blocking: func(release <-chan struct{}) Layer {
				return Layer{
					Name: "blocking",
					StatsGroups: func(context.Context) []slog.Attr {
						<-release
						return nil
					},
				}
			},
			Counted: func(calls *atomic.Int32) Layer {
				return Layer{
					Name: "counted",
					StatsGroups: func(context.Context) []slog.Attr {
						calls.Add(1)
						return nil
					},
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				assertNoHookAfterTheAbandon(t, tt.Blocking, tt.Counted)
			})
		})
	}
}

func assertNoHookAfterTheAbandon(
	t *testing.T,
	blocking func(release <-chan struct{}) Layer,
	counted func(calls *atomic.Int32) Layer,
) {
	t.Helper()
	logs := &logtest.Buffer{}
	release := make(chan struct{})
	var calls atomic.Int32
	running := startStats(t, logs, alwaysServed, blocking(release), counted(&calls))
	time.Sleep(statsInterval + tickSlack)
	synctest.Wait()
	_, err := running.Stop(t)
	close(release)
	synctest.Wait()
	if !errors.Is(err, ctxtime.ErrStepAbandoned) {
		t.Fatalf("stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
	}
	difftest.Assert(t, "stats lines", []map[string]any(nil), logs.All(t, EventPipelineStats))
	difftest.Assert(t, "later layer's hook calls", int32(0), calls.Load())
	difftest.Assert(t, "alert lines", []string(nil), windowsLines(t, logs))
}

func TestTheReportIntervalFallsBackToTheDefault(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want time.Duration
	}{
		{"unset", 0, statsInterval},
		{"set", quickInterval, quickInterval},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				running := startStatsEvery(t, logs, tt.args, alwaysServed)
				time.Sleep(tt.want - tickSlack)
				synctest.Wait()
				before := len(logs.All(t, EventPipelineStats))
				time.Sleep(2 * tickSlack)
				synctest.Wait()
				difftest.Assert(
					t,
					"reports before and after one interval",
					[]int{0, 1},
					[]int{before, len(logs.All(t, EventPipelineStats))},
				)
				if _, err := running.Stop(t); err != nil {
					t.Fatalf("stop: %v", err)
				}
			})
		})
	}
}
