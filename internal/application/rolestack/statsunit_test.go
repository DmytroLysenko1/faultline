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
	missingRecords   = 5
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

func alertLines(t *testing.T, logs *logtest.Buffer) []string {
	t.Helper()
	var events []string
	for _, message := range logtest.Messages(logs.Records(t)) {
		if strings.HasPrefix(message, "windows.") || strings.HasPrefix(message, "journal.") {
			events = append(events, message)
		}
	}
	return events
}

func seriesLimitLayer() Layer {
	return Layer{
		Name:   "a",
		Alerts: selfalert.GraphRules(tickWatermarkLag),
		Sample: func(_ context.Context, sample *selfalert.Sample) {
			sample.Graph = &selfalert.Graph{
				SeriesLimitReached: true,
			}
		},
	}
}

func TestStatsDoesNotReportBeforeServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		var served atomic.Bool
		running := startStats(t, logs, served.Load, seriesLimitLayer())
		time.Sleep(quietTicks*ReportInterval + tickSlack)
		synctest.Wait()
		difftest.Assert(t, "lines before serving", []string(nil), logtest.Messages(logs.Records(t)))
		served.Store(true)
		time.Sleep(ReportInterval)
		synctest.Wait()
		difftest.Assert(t, "stats lines", 1, len(logs.All(t, EventPipelineStats)))
		difftest.Assert(t, "alert lines", []string{selfalert.SeriesLimitReached}, alertLines(t, logs))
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
				difftest.Assert(t, "alert lines", []string(nil), alertLines(t, logs))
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
			Name:   "b",
			Alerts: selfalert.FeedRules(),
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.Feed = &selfalert.Feed{
					GapRecords: missingRecords,
				}
			},
			StatsGroups: func(context.Context) []slog.Attr {
				return []slog.Attr{slog.Group("second", slog.Int("value", 2))}
			},
		}
		running := startStats(t, logs, alwaysServed, first, second)
		time.Sleep(ReportInterval + tickSlack)
		synctest.Wait()
		want := []string{selfalert.SeriesLimitReached, selfalert.SequenceGap}
		difftest.Assert(t, "alert lines", want, alertLines(t, logs))
		line := statsLine(t, logs)
		firstAt, secondAt, alertsAt := strings.Index(line, `"first"`), strings.Index(line, `"second"`),
			strings.Index(line, `"alerts"`)
		if firstAt < 0 || firstAt > secondAt || secondAt > alertsAt {
			t.Errorf("groups out of order in %s", line)
		}
		raised := map[string]any{
			selfalert.SeriesLimitReached: "raised",
			selfalert.SequenceGap:        "raised",
		}
		difftest.Assert(t, "alerts of the first tick", raised, firstAlerts(t, logs, slices.Collect(maps.Keys(raised))))
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func TestTheReportPrintsThreeStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		tokens := Layer{
			Name:   "tokens",
			Alerts: selfalert.WriteRules(),
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.Writes = &selfalert.Writes{}
			},
		}
		running := startStats(t, logs, alwaysServed, seriesLimitLayer(), tokens)
		time.Sleep(ReportInterval + tickSlack)
		synctest.Wait()
		want := map[string]any{
			"windows.series_limit_reached": "raised",
			"nats.write_probe_stale":       "ok",
			"nats.write_not_denied":        "unknown",
		}
		difftest.Assert(t, "states of the first report", want, firstAlerts(t, logs, slices.Collect(maps.Keys(want))))
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func TestAnAlertLineNamesTheWorstPartition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		lagging := Layer{
			Name:   "lagging",
			Alerts: selfalert.FeedRules(),
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.Feed = &selfalert.Feed{
					Lags: []selfalert.Measure{
						selfalert.Exactly(1).Of("p0"),
						selfalert.Exactly(45).Of("p1"),
						selfalert.AtLeast(99).Of("p2"),
						selfalert.AtLeast(0).Of("p3"),
					},
				}
			},
		}
		running := startStats(t, logs, alwaysServed, lagging)
		time.Sleep(quietTicks*ReportInterval + tickSlack)
		synctest.Wait()
		want := []map[string]any{
			{
				"state":     "raised",
				"value":     99.0,
				"threshold": 30.0,
				"worst":     "p2",
				"above":     2.0,
				"unknown":   1.0,
			},
		}
		got := logtest.Picked(logs.All(t, "feed.lag_high"), "state", "value", "threshold", "worst", "above", "unknown")
		difftest.Assert(t, "lag lines", want, got)
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

func TestLayersAreAskedBeforeEveryReport(t *testing.T) {
	type want struct {
		Asked    []time.Duration
		Reported []time.Duration
	}
	tests := []struct {
		name        string
		args        time.Duration
		servedAfter time.Duration
		want        want
	}{
		{
			name:        "six seconds ahead and only while the role serves",
			args:        ReportInterval,
			servedAfter: 45 * time.Second,
			want: want{
				Asked:    []time.Duration{54 * time.Second, 84 * time.Second, 114 * time.Second},
				Reported: []time.Duration{60 * time.Second, 90 * time.Second, 120 * time.Second},
			},
		},
		{
			name:        "half an interval ahead when the interval is short",
			args:        quickInterval,
			servedAfter: 115 * time.Second,
			want: want{
				Asked:    []time.Duration{117500 * time.Millisecond, 122500 * time.Millisecond},
				Reported: []time.Duration{120 * time.Second, 125 * time.Second},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				began := time.Now()
				var got want
				var served atomic.Bool
				asked := Layer{
					Name: "asked",
					Refresh: func() {
						got.Asked = append(got.Asked, time.Since(began))
					},
					StatsGroups: func(context.Context) []slog.Attr {
						got.Reported = append(got.Reported, time.Since(began))
						return nil
					},
				}
				running := startStatsEvery(t, &logtest.Buffer{}, tt.args, served.Load, Layer{
					Name: "no hook",
				}, asked)
				time.Sleep(tt.servedAfter + tickSlack)
				served.Store(true)
				time.Sleep(125*time.Second - tt.servedAfter)
				synctest.Wait()
				served.Store(false)
				if _, err := running.Stop(t); err != nil {
					t.Fatalf("stop: %v", err)
				}
				difftest.Assert(t, "asked and reported", tt.want, got)
			})
		})
	}
}

func TestAReporterHeldTooLongStillAsksBeforeItReports(t *testing.T) {
	const rounds = 40
	skipped := 0
	for range rounds {
		synctest.Test(t, func(t *testing.T) {
			asked, reported, unasked := 0, 0, 0
			running := startStatsEvery(t, &logtest.Buffer{}, ReportInterval, alwaysServed, Layer{
				Name: "asked",
				Refresh: func() {
					asked++
				},
				StatsGroups: func(context.Context) []slog.Attr {
					reported++
					if reported == 1 {
						time.Sleep(ReportInterval + RefreshAhead)
					}
					if asked < reported {
						unasked++
					}
					return nil
				},
			})
			time.Sleep(3*ReportInterval + tickSlack)
			synctest.Wait()
			skipped += unasked
			if _, err := running.Stop(t); err != nil {
				t.Fatalf("stop: %v", err)
			}
		})
	}
	difftest.Assert(t, "reports without a question before them", 0, skipped)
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
			Name:   "behind",
			Alerts: selfalert.GraphRules(tickWatermarkLag - time.Nanosecond),
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				sample.Graph = &selfalert.Graph{
					Watermark:      time.Now().Add(-tickWatermarkLag),
					WatermarkKnown: true,
				}
			},
		}
		running := startStats(t, logs, alwaysServed, behind)
		time.Sleep(lagRaiseTicks*ReportInterval + tickSlack)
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
		time.Sleep(ReportInterval + tickSlack)
		synctest.Wait()
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
		difftest.Assert(t, "alert lines", []string{selfalert.SeriesLimitReached}, alertLines(t, logs))
		want := []string{"alerts", "final", "level", "msg", "time"}
		for _, record := range logs.All(t, EventPipelineStats) {
			difftest.Assert(t, "stats line keys", want, slices.Sorted(maps.Keys(record)))
		}
	})
}

func TestAnEmptySampleRaisesNoAlert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		running := startStats(t, logs, alwaysServed, Layer{
			Name:   "silent",
			Alerts: slices.Concat(selfalert.GraphRules(tickWatermarkLag), selfalert.FeedRules()),
		})
		time.Sleep(emptyTicks*ReportInterval + tickSlack)
		synctest.Wait()
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop: %v", err)
		}
		difftest.Assert(t, "alert lines", []string(nil), alertLines(t, logs))
		for _, record := range logs.All(t, EventPipelineStats) {
			alerts, _ := record["alerts"].(map[string]any)
			difftest.Assert(t, "printed alerts", len(selfalert.GraphRules(0))+len(selfalert.FeedRules()), len(alerts))
			for event, state := range alerts {
				if state != "unknown" {
					t.Errorf("alert %s is %v on an empty sample, want unknown", event, state)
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
		time.Sleep(ReportInterval + tickSlack)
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
		var served atomic.Bool
		running := startStats(t, logs, served.Load, blockingUntilTheStopEnds())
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

func blockingUntilTheStopEnds() Layer {
	return Layer{
		Name: "blocking",
		StatsGroups: func(ctx context.Context) []slog.Attr {
			<-ctx.Done()
			return []slog.Attr{slog.String("blocking", "released")}
		},
	}
}

func TestAFinalReportCutBeforeItsLastLayerIsLoggedAsIncomplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		later := Layer{
			Name: "later",
			StatsGroups: func(context.Context) []slog.Attr {
				return []slog.Attr{slog.String("later", "asked")}
			},
		}
		var served atomic.Bool
		running := startStats(t, logs, served.Load, blockingUntilTheStopEnds(), later)
		served.Store(true)
		if _, err := running.Stop(t); err != nil {
			t.Fatalf("stop = %v, want nil", err)
		}
		want := []map[string]any{
			{
				"final":      true,
				"incomplete": true,
				"blocking":   "released",
			},
		}
		got := logtest.Picked(FinalReports(t, logs), "final", "incomplete", "blocking", "later")
		difftest.Assert(t, "final reports", want, got)
	})
}

func TestAnAbandonedReporterCallsNoHookAfterItsStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logtest.Buffer{}
		release := make(chan struct{})
		var reported atomic.Int32
		hanging := Layer{
			Name:   "hanging",
			Alerts: selfalert.GraphRules(tickWatermarkLag),
			Sample: func(_ context.Context, sample *selfalert.Sample) {
				<-release
				sample.Graph = &selfalert.Graph{
					SeriesLimitReached: true,
				}
			},
			StatsGroups: func(context.Context) []slog.Attr {
				reported.Add(1)
				return nil
			},
		}
		running := startStats(t, logs, alwaysServed, hanging)
		time.Sleep(ReportInterval + tickSlack)
		synctest.Wait()
		_, err := running.Stop(t)
		close(release)
		synctest.Wait()
		if !errors.Is(err, ctxtime.ErrStepAbandoned) {
			t.Fatalf("stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
		}
		difftest.Assert(t, "stats lines", []map[string]any(nil), logs.All(t, EventPipelineStats))
		difftest.Assert(t, "statsGroups calls", int32(0), reported.Load())
		difftest.Assert(t, "alert lines", []string(nil), alertLines(t, logs))
	})
}

type gate chan struct{}

func (g gate) passed(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-g:
		return true
	}
}

func gatedLayer(printed *uint64, sampling, reading gate) Layer {
	return Layer{
		Name:   "gated",
		Alerts: selfalert.GraphRules(tickWatermarkLag),
		Sample: func(ctx context.Context, sample *selfalert.Sample) {
			if sampling.passed(ctx) {
				sample.Graph = &selfalert.Graph{}
			}
		},
		StatsGroups: func(ctx context.Context) []slog.Attr {
			fresh := uint64(time.Now().Unix()) - *printed
			*printed += fresh
			return []slog.Attr{
				slog.Uint64("fresh", fresh),
				slog.Bool("whole", reading.passed(ctx)),
			}
		},
	}
}

func TestAReportCaughtByTheStopIsPrintedWhole(t *testing.T) {
	tests := []struct {
		name string
		args func(sampling, reading gate) (open, held gate)
	}{
		{
			name: "caught while it samples",
			args: func(sampling, reading gate) (open, held gate) {
				return reading, sampling
			},
		},
		{
			name: "caught while it reads the groups",
			args: func(sampling, reading gate) (open, held gate) {
				return sampling, reading
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := &logtest.Buffer{}
				sampling, reading := make(gate), make(gate)
				open, held := tt.args(sampling, reading)
				close(open)
				printed := uint64(time.Now().Unix())
				running := startStats(t, logs, alwaysServed, gatedLayer(&printed, sampling, reading))
				time.Sleep(ReportInterval)
				synctest.Wait()
				stopped := make(chan error, 1)
				go func() {
					_, err := running.Stop(t)
					stopped <- err
				}()
				synctest.Wait()
				close(held)

				if err := <-stopped; err != nil {
					t.Fatalf("stop: %v", err)
				}

				var got []map[string]any
				for _, line := range logs.All(t, EventPipelineStats) {
					alerts, _ := line["alerts"].(map[string]any)
					got = append(got, map[string]any{
						"final":        line["final"],
						"fresh":        line["fresh"],
						"whole":        line["whole"],
						"series limit": alerts[selfalert.SeriesLimitReached],
					})
				}
				difftest.Assert(t, "reports", []map[string]any{
					{
						"final":        false,
						"fresh":        float64(30),
						"whole":        true,
						"series limit": "ok",
					},
					{
						"final":        true,
						"fresh":        float64(0),
						"whole":        true,
						"series limit": "ok",
					},
				}, got)
			})
		})
	}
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
					Name:   "blocking",
					Alerts: selfalert.GraphRules(tickWatermarkLag),
					Sample: func(_ context.Context, sample *selfalert.Sample) {
						<-release
						sample.Graph = &selfalert.Graph{
							SeriesLimitReached: true,
						}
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
	time.Sleep(ReportInterval + tickSlack)
	synctest.Wait()
	_, err := running.Stop(t)
	close(release)
	synctest.Wait()
	if !errors.Is(err, ctxtime.ErrStepAbandoned) {
		t.Fatalf("stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
	}
	difftest.Assert(t, "stats lines", []map[string]any(nil), logs.All(t, EventPipelineStats))
	difftest.Assert(t, "later layer's hook calls", int32(0), calls.Load())
	difftest.Assert(t, "alert lines", []string(nil), alertLines(t, logs))
}

func TestTheReportIntervalFallsBackToTheDefault(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want time.Duration
	}{
		{"unset", 0, ReportInterval},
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
