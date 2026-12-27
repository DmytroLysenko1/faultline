package partition

import (
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/memgraph"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	stuckWatermark  = time.Hour
	missingGraph    = "no graph"
	reportEvery     = time.Millisecond
	reportsExpected = 3
)

func reportedAt() time.Time {
	return time.Unix(1_700_000_000, 0)
}

func TestTheFeedSampleCarriesTheNumbersOfItsAlerts(t *testing.T) {
	got := feedSample(&feed.Stats{
		SequenceGapRecords:       1,
		DeadLettered:             2,
		HeartbeatConflicts:       10,
		HeartbeatConflictsUnread: 3,
	}, selfalert.Within(4*time.Second, 5*time.Second).Of(partitionP0))

	difftest.Assert(t, "feed", &selfalert.Feed{
		Lags: []selfalert.Measure{
			{
				AtLeast:   4,
				AtMost:    5,
				Partition: "p0",
			},
		},
		GapRecords:      1,
		PoisonRecords:   2,
		ConflictsUnread: 3,
	}, got)
}

func TestTheFeedGroupNamesEveryCounter(t *testing.T) {
	stats := feed.Stats{
		Read:                     1,
		DeliveredBatches:         2,
		Heartbeats:               3,
		Held:                     4,
		Released:                 5,
		ConsumerResets:           6,
		IdentityCheckFailures:    7,
		SequenceGapRecords:       8,
		ReceivedAtClamped:        9,
		ClockSkewMax:             1500 * time.Microsecond,
		Stop:                     feed.StopIdentity,
		DeadLettered:             10,
		HeartbeatsWritten:        11,
		HeartbeatConflicts:       12,
		HeartbeatConflictsUnread: 13,
		HeartbeatFailures:        14,
		HeartbeatsUnconditional:  15,
		PurgedThrough:            16,
		PurgeFailures:            17,
	}
	want := map[string]any{
		"partition":                  "p0",
		"read":                       uint64(1),
		"delivered_batches":          uint64(2),
		"heartbeats":                 uint64(3),
		"held":                       uint64(4),
		"released":                   uint64(5),
		"consumer_resets":            uint64(6),
		"identity_check_failures":    uint64(7),
		"sequence_gap_records":       uint64(8),
		"received_at_clamped":        uint64(9),
		"clock_skew_max_ms":          1.5,
		"stop":                       "identity",
		"dead_lettered":              uint64(10),
		"heartbeats_written":         uint64(11),
		"heartbeat_conflicts":        uint64(12),
		"heartbeat_conflicts_unread": uint64(13),
		"heartbeat_failures":         uint64(14),
		"heartbeats_unconditional":   uint64(15),
		"purged_through":             uint64(16),
		"purge_failures":             uint64(17),
	}
	difftest.Assert(t, "feed", want, logtest.AttrValues(feedValue(partitionP0, &stats, nil, reportedAt()).Group()))

	stats.BeforeStartRecords = 18
	want["before_start_records"] = uint64(18)
	difftest.Assert(t, "feed that left records out", want, logtest.AttrValues(feedValue(partitionP0, &stats, nil, reportedAt()).Group()))

	stats.DeadLetterStalled = reportedAt().Add(-90 * time.Second)
	stats.DeadLetterLastError = "timeout"
	want["dead_letter_stalled_seconds"] = float64(90)
	want["dead_letter_last_error"] = "timeout"
	difftest.Assert(t, "stalled feed", want, logtest.AttrValues(feedValue(partitionP0, &stats, nil, reportedAt()).Group()))
}

func TestTheCheckpointGroupPrintsOnlyWhatHappened(t *testing.T) {
	type args struct {
		stats   checkpoint.Stats
		spooled processing.CheckpointStats
		timings *processing.Timings
	}
	tests := []struct {
		name string
		args args
		want map[string]any
	}{
		{
			name: "nothing committed and no timings",
			args: args{
				stats: checkpoint.Stats{
					Epoch: 3,
				},
			},
			want: map[string]any{
				"epoch":                      uint64(3),
				"applied_through":            uint64(0),
				"committed_through":          uint64(0),
				"unsecured_at_least_seconds": float64(0),
				"spool_failed": map[string]any{
					"begin": uint64(0),
					"write": uint64(0),
					"close": uint64(0),
				},
			},
		},
		{
			name: "committed, measured and failed",
			args: args{
				stats: checkpoint.Stats{
					Epoch:            4,
					CommittedThrough: 41,
					CommittedAt:      reportedAt().Add(-2 * time.Second),
					LastBytes:        2048,
					LastUpload:       500 * time.Millisecond,
					LastFailure:      "upload/bucket_full",
					LastSweepError:   "timeout",
					Skipped: map[string]uint64{
						"busy":        1,
						"bucket_full": 2,
					},
				},
				spooled: processing.CheckpointStats{
					AppliedThrough: 42,
					Unsecured: processing.FirstUnsecured{
						AppliedAt: reportedAt().Add(-3 * time.Second),
					},
					Failed: [processing.CheckpointSteps]uint64{
						processing.CheckpointBegin: 5,
						processing.CheckpointWrite: 6,
						processing.CheckpointClose: 7,
					},
				},
				timings: &processing.Timings{
					Checkpoint: 2500 * time.Microsecond,
				},
			},
			want: map[string]any{
				"epoch": uint64(4),
				"skipped": map[string]any{
					"busy":        uint64(1),
					"bucket_full": uint64(2),
				},
				"spool_failed": map[string]any{
					"begin": uint64(5),
					"write": uint64(6),
					"close": uint64(7),
				},
				"committed_age_seconds":      float64(2),
				"applied_through":            uint64(42),
				"committed_through":          uint64(41),
				"unsecured_at_least_seconds": float64(3),
				"bytes":                      int64(2048),
				"upload_seconds":             0.5,
				"pause_max_ms":               2.5,
				"last_failure":               "upload/bucket_full",
				"last_sweep_error":           "timeout",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := checkpointValue(&tt.args.stats, &partitionWork{
				progress: &journalProgress{},
				spooled:  tt.args.spooled,
			}, tt.args.timings, reportedAt())
			difftest.Assert(t, "checkpoint", tt.want, logtest.AttrValues(got.Group()))
		})
	}
}

func TestTheLeaseGroupNamesEveryCounter(t *testing.T) {
	stats := &lease.Stats{
		Held:          true,
		RenewFailures: 1,
		RenewAge:      1500 * time.Millisecond,
		LostWrites:    2,
	}
	want := map[string]any{
		"held":              true,
		"renew_failures":    uint64(1),
		"renew_age_seconds": 1.5,
		"lost_writes":       uint64(2),
	}
	difftest.Assert(t, "lease", want, logtest.AttrValues(leaseValue(stats).Group()))
}

func committedOnce(run *partitionRun) func() bool {
	return func() bool {
		stats := run.unit.store.Stats()
		return !stats.CommittedAt.IsZero() && stats.LastBytes > 0
	}
}

func valueOf(group any, name string) any {
	named, _ := group.(map[string]any)
	return named[name]
}

func namesOf(groups []slog.Attr) []string {
	var names []string
	for _, group := range groups {
		names = append(names, group.Key)
	}
	return names
}

func keysOf(group any) []string {
	named, _ := group.(map[string]any)
	return slices.Sorted(maps.Keys(named))
}

func TestTheReportShowsWhatWasReadAppliedAndCommitted(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	waittest.EventuallyWithin(t, "a committed checkpoint", checkpointDeadline, committedOnce(run))
	appendBroken(t, cluster.URLs()...)
	waittest.EventuallyWithin(t, "a dead-lettered record", checkpointDeadline, func() bool {
		return run.unit.feed.Stats().DeadLettered == 1
	})

	report := run.unit.statsGroups(t.Context())

	printed := logtest.AttrValues(report)
	difftest.Assert(t, "groups", []string{
		"feed", "checkpoint", "lease",
		"revision", "nodes", "edges", "pairing", "graph", "windows", "cardinality", "sketch", "pipeline",
	}, namesOf(report))
	difftest.Assert(t, "keys", map[string][]string{
		"feed": {
			"clock_skew_max_ms", "consumer_resets", "dead_lettered", "delivered_batches", "finished_through",
			"heartbeat_conflicts", "heartbeat_conflicts_unread", "heartbeat_failures", "heartbeats",
			"heartbeats_unconditional", "heartbeats_written", "held", "identity_check_failures",
			"lag_at_least_seconds", "lag_at_most_seconds", "partition", "pending_records", "purge_failures",
			"purged_through", "read", "read_through", "reading_age_seconds", "received_at_clamped", "released",
			"sequence_gap_records", "stop",
		},
		"checkpoint": {
			"applied_through", "bytes", "committed_age_seconds", "committed_through", "epoch", "pause_max_ms",
			"skipped", "spool_failed", "unsecured_at_least_seconds", "unsecured_at_most_seconds", "upload_seconds",
		},
		"lease": {
			"held", "lost_writes", "renew_age_seconds", "renew_failures",
		},
	}, map[string][]string{
		"feed":       keysOf(printed["feed"]),
		"checkpoint": keysOf(printed["checkpoint"]),
		"lease":      keysOf(printed["lease"]),
	})
	difftest.Assert(t, "values of the live sources", map[string]any{
		"feed.partition":      partitionP0,
		"feed.dead_lettered":  uint64(1),
		"checkpoint.epoch":    uint64(1),
		"lease.held":          true,
		"pairing.max_pending": int64(run.unit.config.Options.Limits.MaxPending),
	}, map[string]any{
		"feed.partition":      valueOf(printed["feed"], "partition"),
		"feed.dead_lettered":  valueOf(printed["feed"], "dead_lettered"),
		"checkpoint.epoch":    valueOf(printed["checkpoint"], "epoch"),
		"lease.held":          valueOf(printed["lease"], "held"),
		"pairing.max_pending": valueOf(printed["pairing"], "max_pending"),
	})
	var sample selfalert.Sample
	run.unit.sample(t.Context(), &sample)
	difftest.Assert(t, "poison records of the live sample", uint64(1), sample.Feed.PoisonRecords)
	run.StopCleanly(t)
	assertPositionsAfterTheStop(t, run)
}

func assertPositionsAfterTheStop(t *testing.T, run *partitionRun) {
	t.Helper()
	printed := logtest.AttrValues(run.unit.statsGroups(t.Context()))
	read, _ := valueOf(printed["feed"], "read_through").(uint64)
	applied, _ := valueOf(printed["checkpoint"], "applied_through").(uint64)
	if applied < 1 || read <= 1 {
		t.Errorf("read through %d, applied through %d, want both past the first record", read, applied)
	}
	difftest.Assert(t, "positions after the final checkpoint", map[string]any{
		"feed.finished_through":        read,
		"checkpoint.committed_through": applied,
	}, map[string]any{
		"feed.finished_through":        valueOf(printed["feed"], "finished_through"),
		"checkpoint.committed_through": valueOf(printed["checkpoint"], "committed_through"),
	})
}

func reporterOf(running *unit, source timeSource) *unit {
	return &unit{
		config:   running.config,
		label:    running.label,
		resumed:  running.resumed,
		feed:     running.feed,
		store:    running.store,
		lease:    running.lease,
		pipeline: running.pipeline,
		clock:    source,
	}
}

func TestTheReportDatesAStalledDeadLetterByTheClock(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	run := startPartitionThrough(t, finalOnlyConfig(t), cluster, proxy)
	waittest.Eventually(t, "serving", run.Life.Served)
	proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(frame.Subject, "dlq.") {
			return natsjstest.Answer([]byte(`{"error":{"code":400,"err_code":10002}}`))
		}
		return natsjstest.Forward()
	})
	appendBroken(t, cluster.URLs()...)
	waittest.EventuallyWithin(t, "a stalled dead letter", checkpointDeadline, func() bool {
		return !run.unit.feed.Stats().DeadLetterStalled.IsZero()
	})
	reporter := reporterOf(run.unit, clocktest.Fixed{
		At: run.unit.feed.Stats().DeadLetterStalled.Add(90 * time.Second),
	})

	printed := logtest.AttrValues(reporter.progressGroups(nil))

	difftest.Assert(t, "seconds since the stall", any(float64(90)), valueOf(printed["feed"], "dead_letter_stalled_seconds"))
	proxy.Intercept(nil)
	run.StopCleanly(t)
}

func TestTheReportAndTheSampleSayHowLongAnOpenRecordWaits(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	run := startPartitionThrough(t, finalOnlyConfig(t), cluster, proxy)
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(frame.Subject, deadLetterPrefix) {
			return natsjstest.Answer([]byte(`{"error":{"code":400,"err_code":10002}}`))
		}
		return natsjstest.Forward()
	})
	appendBroken(t, cluster.URLs()...)
	waittest.EventuallyWithin(t, "a stalled dead letter", checkpointDeadline, func() bool {
		return !run.unit.feed.Stats().DeadLetterStalled.IsZero()
	})
	open, first := run.unit.feed.Progress(), run.unit.pipeline.CheckpointStats().Unsecured
	asked := first.AppliedAt.Add(90 * time.Second)
	reading := run.readTail(t, cluster.URLs()[0])
	reading.ServerTime, reading.TakenAt = open.WaitingSince.Add(25*time.Second), asked.Add(-20*time.Second)
	reporter := reporterOf(run.unit, clocktest.Fixed{
		At: asked,
	})
	if err := reporter.follow(reading); err != nil {
		t.Fatalf("follow: %v", err)
	}

	printed := logtest.AttrValues(reporter.progressGroups(nil))
	sample := selfalert.Sample{
		Now: asked,
	}
	reporter.sampleJournal(&sample)

	if open.ReadThrough == open.FinishedThrough {
		t.Fatalf("read and finished through %d, want one record in hand", open.ReadThrough)
	}
	difftest.Assert(t, "report", map[string]any{
		"feed.read_through":                     open.ReadThrough,
		"feed.finished_through":                 open.FinishedThrough,
		"feed.reading_age_seconds":              float64(20),
		"feed.lag_at_least_seconds":             float64(25),
		"feed.lag_at_most_seconds":              float64(45),
		"checkpoint.unsecured_at_least_seconds": float64(90),
	}, map[string]any{
		"feed.read_through":                     valueOf(printed["feed"], "read_through"),
		"feed.finished_through":                 valueOf(printed["feed"], "finished_through"),
		"feed.reading_age_seconds":              valueOf(printed["feed"], "reading_age_seconds"),
		"feed.lag_at_least_seconds":             valueOf(printed["feed"], "lag_at_least_seconds"),
		"feed.lag_at_most_seconds":              valueOf(printed["feed"], "lag_at_most_seconds"),
		"checkpoint.unsecured_at_least_seconds": valueOf(printed["checkpoint"], "unsecured_at_least_seconds"),
	})
	difftest.Assert(t, "lag of the sample", []selfalert.Measure{
		selfalert.Within(25*time.Second, 45*time.Second).Of(partitionP0),
	}, sample.Feed.Lags)
	difftest.Assert(t, "unsaved work of the sample", []selfalert.Measure{
		selfalert.Exactly(90).Of(partitionP0),
	}, sample.Checkpoint.Unsecured)
	proxy.Intercept(nil)
	run.StopCleanly(t)
}

func TestACheckpointThatCannotOpenItsSpoolIsInTheReport(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	run := startPartition(t, config, cluster.URLs())
	waittest.Eventually(t, "serving", run.Life.Served)
	if err := os.RemoveAll(config.Options.CheckpointDir); err != nil {
		t.Fatal(err)
	}
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	var printed any
	waittest.EventuallyWithin(t, "a checkpoint that failed to begin", checkpointDeadline, func() bool {
		printed = logtest.AttrValues(run.unit.progressGroups(nil))["checkpoint"]
		return valueOf(valueOf(printed, "spool_failed"), "begin") != uint64(0)
	})

	difftest.Assert(t, "what else the group says", map[string]any{
		"write":        uint64(0),
		"close":        uint64(0),
		"last_failure": nil,
		"age":          nil,
	}, map[string]any{
		"write":        valueOf(valueOf(printed, "spool_failed"), "write"),
		"close":        valueOf(valueOf(printed, "spool_failed"), "close"),
		"last_failure": valueOf(printed, "last_failure"),
		"age":          valueOf(printed, "committed_age_seconds"),
	})
	if err := os.MkdirAll(config.Options.CheckpointDir, 0o700); err != nil {
		t.Fatal(err)
	}
	run.StopCleanly(t)
}

func TestTheReportDatesItselfByTheClockAndCarriesThePausesOfThePipeline(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	run.StopCleanly(t)
	builder := processingtest.NewBuilder(t)
	applyCalls(t, builder, 1, 1, reportedAt())
	snapshot := builder.Snapshot()
	run.unit.graph = &memgraph.Store{}
	if err := run.unit.graph.Publish(t.Context(), snapshot); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	asked := run.unit.store.Stats().CommittedAt.Add(7 * time.Second)
	run.unit.clock = clocktest.Fixed{
		At: asked,
	}

	printed := logtest.AttrValues(run.unit.statsGroups(t.Context()))

	difftest.Assert(t, "ages", map[string]any{
		"checkpoint.committed_age_seconds": float64(7),
		"windows.watermark_lag_seconds":    asked.Sub(snapshot.Watermark).Seconds(),
	}, map[string]any{
		"checkpoint.committed_age_seconds": valueOf(printed["checkpoint"], "committed_age_seconds"),
		"windows.watermark_lag_seconds":    valueOf(printed["windows"], "watermark_lag_seconds"),
	})
	pause, _ := valueOf(printed["checkpoint"], "pause_max_ms").(float64)
	iteration, _ := valueOf(printed["pipeline"], "iteration_max_us").(int64)
	if pause <= 0 || iteration <= 0 {
		t.Errorf("longest pause %v ms, longest iteration %v us; want both of the final checkpoint", pause, iteration)
	}
}

func TestACommitThatLandsWhileTheReportAsksForTheTimeIsNotFromTheFuture(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, finalOnlyConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	reporter := reporterOf(run.unit, &clocktest.Hooked{
		Manual: clocktest.NewManual(time.Now()),
		AfterRead: func() {
			run.StopCleanly(t)
		},
	})

	printed := logtest.AttrValues(reporter.progressGroups(nil))

	if run.unit.store.Stats().CommittedAt.IsZero() {
		t.Fatal("the stop committed nothing while the report asked for the time")
	}
	difftest.Assert(t, "age of a commit that is not in the report yet", any(nil),
		valueOf(printed["checkpoint"], "committed_age_seconds"))
}

func TestTheWatermarkAlertUsesTheLimitOfTheConfig(t *testing.T) {
	config := testConfig(t)
	config.Options.Limits.Windows.Delay = 5 * time.Second
	config.Options.Limits.EarlyFirePeriod = 2 * time.Second
	config.Options.IdleAfter = 3 * time.Second
	tests := []struct {
		name string
		args time.Duration
		want string
	}{
		{
			name: "at the limit",
			args: 40 * time.Second,
			want: "ok",
		},
		{
			name: "past the limit",
			args: 40*time.Second + time.Nanosecond,
			want: "raised",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator := selfalert.NewEvaluator(config.alerts())
			for range 3 {
				evaluator.Evaluate(&selfalert.Sample{
					Now: reportedAt().Add(tt.args),
					Graph: &selfalert.Graph{
						Watermark:      reportedAt(),
						WatermarkKnown: true,
					},
				})
			}

			difftest.Assert(t, "state", map[string]string{
				selfalert.WatermarkLagHigh: tt.want,
			}, rolestacktest.AlertStates(t, evaluator, selfalert.WatermarkLagHigh))
		})
	}
}

func TestTheCheckpointAlertUsesTheLimitOfTheConfig(t *testing.T) {
	config := testConfig(t)
	config.Options.Limits.EarlyFirePeriod = 2 * time.Second
	config.Options.CheckpointInterval = time.Minute
	limit := 62*time.Second + config.Options.Checkpoint(provisionEpoch).WorstCycle()
	tests := []struct {
		name string
		args time.Duration
		want string
	}{
		{
			name: "at the limit",
			args: limit,
			want: "ok",
		},
		{
			name: "past the limit",
			args: limit + time.Millisecond,
			want: "raised",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator := selfalert.NewEvaluator(config.alerts())
			for report := range 3 {
				evaluator.Evaluate(&selfalert.Sample{
					Now: reportedAt().Add(time.Duration(report) * rolestack.ReportInterval),
					Checkpoint: &selfalert.Checkpoint{
						Unsecured: []selfalert.Measure{
							selfalert.Within(tt.args, tt.args),
						},
					},
				})
			}

			difftest.Assert(t, "state", map[string]string{
				selfalert.CheckpointStale: tt.want,
			}, rolestacktest.AlertStates(t, evaluator, selfalert.CheckpointStale))
		})
	}
}

func TestAGraphFailureKeepsTheJournalGroupsAndTheAlerts(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	waittest.Eventually(t, "serving", run.Life.Served)
	stuck := &memgraph.Store{}
	builder := processingtest.NewBuilder(t)
	behind := reportedAt()
	applyCalls(t, builder, 1, 1, behind)
	if err := stuck.Publish(t.Context(), builder.Snapshot()); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	evaluator := selfalert.NewEvaluator(slices.Concat(selfalert.GraphRules(time.Minute), selfalert.FeedRules()))
	evaluate := func(graph *memgraph.Store) map[string]string {
		run.unit.graph = graph
		sample := &selfalert.Sample{
			Now: behind.Add(stuckWatermark),
		}
		run.unit.sample(t.Context(), sample)
		evaluator.Evaluate(sample)
		return rolestacktest.AlertStates(t, evaluator, selfalert.WatermarkLagHigh, selfalert.SequenceGap)
	}
	want := map[string]string{
		selfalert.WatermarkLagHigh: "raised",
		selfalert.SequenceGap:      "ok",
	}
	for range 3 {
		evaluate(stuck)
	}
	difftest.Assert(t, "states before the graph failed", want, evaluate(stuck))
	missing := &memgraph.Store{}
	for range 3 {
		evaluate(missing)
	}

	difftest.Assert(t, "states after four reports without a graph", want, evaluate(missing))
	report := run.unit.statsGroups(t.Context())
	difftest.Assert(t, "groups", []string{"feed", "checkpoint", "lease"}, namesOf(report))
	run.StopCleanly(t)
}

func TestAStatsLineWithoutAGraphWarnsAndKeepsThePipelineTimingsForTheNextLine(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	run.StopCleanly(t)
	run.unit.graph = &memgraph.Store{}

	run.unit.statsGroups(t.Context())

	failed := run.Logs.All(t, eventStatsFailed)
	difftest.Assert(t, "warnings", 1, len(failed))
	if len(failed) == 1 && !strings.Contains(failed[0]["error"].(string), missingGraph) {
		t.Errorf("pipeline.stats_failed = %v, want the missing graph as its error", failed[0])
	}
	if kept := run.unit.pipeline.TakeTimings(); kept.Iteration <= 0 {
		t.Errorf("timings after a stats line without a graph = %+v, want the iteration kept for the next line", kept)
	}
}

func TestNoReportIsAskedOfAPartitionThatStillStarts(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	first := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	var panicked atomic.Int64
	second := launchReportingPartition(t, integrationConfig(t), reportEvery, &panicked, cluster.URLs()...)
	waiting := logtest.LineWith(t, second.Logs, rolestack.EventState, "state", string(rolestack.StateWaitingLease))
	waittest.EventuallyWithin(t, "second waiting for the lease", takeoverDeadline, waiting)
	first.StopCleanly(t)
	waittest.EventuallyWithin(t, "second serving", takeoverDeadline, second.Life.Served)
	waittest.EventuallyWithin(t, "reports of the restored partition", takeoverDeadline, func() bool {
		return len(second.Logs.All(t, rolestack.EventPipelineStats)) >= reportsExpected
	})
	served := second.Logs.All(t, rolestack.EventPipelineStats)

	second.StopCleanly(t)

	difftest.Assert(t, "reports that panicked", int64(0), panicked.Load())
	messages := logtest.Messages(second.Logs.Records(t))
	restored := slices.Index(messages, eventFeedResumed)
	reported := slices.Index(messages, rolestack.EventPipelineStats)
	if restored < 0 || reported < restored {
		t.Errorf("first report on line %d, restored on line %d, want no report before the restore", reported, restored)
	}
	for _, line := range served {
		if line["feed"] == nil || line["pipeline"] == nil {
			t.Errorf("report %v, want the groups of the feed and of the pipeline in every report", line)
		}
	}
}
