package partition

import (
	"errors"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	checkpointImages  = "$O.checkpoints_p0.C."
	deadLetterPrefix  = "dlq."
	checkpointStreams = "$O.checkpoints"
	manySeries        = 1_300_000
)

func TestUnsavedWorkIsJudgedWithTheQueueBeforeIt(t *testing.T) {
	const serverAhead = time.Hour
	now := reportedAt()
	taken := func(age time.Duration) *tail.Reading {
		return &tail.Reading{
			TakenAt:    now.Add(-age),
			ServerTime: now.Add(serverAhead - age),
		}
	}
	first := func(applied, stamped time.Duration) processing.FirstUnsecured {
		return processing.FirstUnsecured{
			AppliedAt: now.Add(-applied),
			StampedAt: now.Add(serverAhead - stamped),
		}
	}
	type args struct {
		first   processing.FirstUnsecured
		reading *tail.Reading
		lag     selfalert.Measure
	}
	caughtUp := selfalert.Within(0, 6*time.Second)
	tests := []struct {
		name string
		args args
		want selfalert.Measure
	}{
		{
			name: "nothing applied and nothing waits",
			args: args{
				reading: taken(6 * time.Second),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtMost: 6,
			},
		},
		{
			name: "nothing applied and the journal is unread",
			args: args{
				lag: selfalert.AtLeast(0),
			},
			want: selfalert.Measure{
				AtMost: math.Inf(1),
			},
		},
		{
			name: "the queue before the pipeline stands",
			args: args{
				reading: taken(6 * time.Second),
				lag:     selfalert.Within(300*time.Second, 306*time.Second),
			},
			want: selfalert.Measure{
				AtMost: 306,
			},
		},
		{
			name: "applied at once and not secured",
			args: args{
				first:   first(90*time.Second, 90*time.Second),
				reading: taken(6 * time.Second),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 90,
				AtMost:  90,
			},
		},
		{
			name: "applied while older records wait",
			args: args{
				first:   first(40*time.Second, 40*time.Second),
				reading: taken(6 * time.Second),
				lag:     selfalert.Within(100*time.Second, 106*time.Second),
			},
			want: selfalert.Measure{
				AtLeast: 40,
				AtMost:  106,
			},
		},
		{
			name: "waited 66 s and applied a second ago",
			args: args{
				first:   first(time.Second, 67*time.Second),
				reading: taken(0),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 1,
				AtMost:  67,
			},
		},
		{
			name: "written after the reading",
			args: args{
				first:   first(time.Second, 2*time.Second),
				reading: taken(6 * time.Second),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 1,
				AtMost:  6,
			},
		},
		{
			name: "applied after the report began",
			args: args{
				first:   first(-time.Second, 5*time.Second),
				reading: taken(0),
				lag:     selfalert.Within(5*time.Second, 5*time.Second),
			},
			want: selfalert.Measure{
				AtMost: 5,
			},
		},
		{
			name: "the reading is too old",
			args: args{
				first:   first(time.Second, 2*time.Second),
				reading: taken(61 * time.Second),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 1,
				AtMost:  math.Inf(1),
			},
		},
		{
			name: "no reading",
			args: args{
				first: first(time.Second, 2*time.Second),
				lag:   caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 1,
				AtMost:  math.Inf(1),
			},
		},
		{
			name: "a record without a stamp",
			args: args{
				first: processing.FirstUnsecured{
					AppliedAt: now.Add(-time.Second),
				},
				reading: taken(6 * time.Second),
				lag:     caughtUp,
			},
			want: selfalert.Measure{
				AtLeast: 1,
				AtMost:  math.Inf(1),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := unsecuredFor(now, tt.args.first, tt.args.reading, tt.args.lag)
			difftest.Assert(t, "unsecured", tt.want, got)
		})
	}
}

func (r *partitionRun) readTail(t *testing.T, url string) *tail.Reading {
	t.Helper()
	reading, err := tail.Read(t.Context(), natsjstest.JetStream(t, url), r.unit.config.Options.Streams, 0, clock.System{})
	if err != nil {
		t.Fatalf("read the tail: %v", err)
	}
	return reading
}

func (r *partitionRun) followed(t *testing.T) {
	t.Helper()
	waittest.Eventually(t, "serving", r.Life.Served)
	waittest.Eventually(t, "the first reading of the tail", func() bool {
		return r.unit.followed.Load() != nil
	})
}

func (r *partitionRun) unsecured(now time.Time) selfalert.Measure {
	return r.unit.work().unsecured(now)
}

func (r *partitionRun) finishedThrough(position uint64) func() bool {
	return func() bool {
		return r.unit.pipeline.CheckpointStats().AppliedThrough >= position &&
			r.unit.feed.Progress().FinishedThrough >= position
	}
}

func TestFollowReturnsTheDoubtOfItsPosition(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	run.StopCleanly(t)
	reading := run.readTail(t, cluster.URLs()[0])
	tests := []struct {
		name    string
		change  func(reading *tail.Reading)
		want    bool
		wantErr error
	}{
		{
			name:   "the reading of this partition",
			change: func(*tail.Reading) {},
			want:   true,
		},
		{
			name: "another partition",
			change: func(reading *tail.Reading) {
				reading.Partition = laterPartition
			},
			wantErr: errForeignPartition,
		},
		{
			name: "a stream created again",
			change: func(reading *tail.Reading) {
				reading.Created = reading.Created.Add(time.Second)
			},
			wantErr: feed.ErrStreamIdentity,
		},
		{
			name: "a tail below the finished position",
			change: func(reading *tail.Reading) {
				reading.Last = 0
			},
			want:    true,
			wantErr: tail.ErrBeyondTail,
		},
		{
			name: "records lost behind the finished position",
			change: func(reading *tail.Reading) {
				reading.First, reading.Last = reading.Last+10, reading.Last+20
			},
			want:    true,
			wantErr: tail.ErrRecordsGone,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			follower := reporterOf(run.unit, clock.System{})
			follower.followed.Store(&followed{
				standing: tail.StandingAt(1),
			})
			changed := *reading
			tt.change(&changed)

			err := follower.follow(&changed)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("follow = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "the reading is kept", tt.want, follower.followed.Load().reading != nil)
		})
	}
}

func TestTheFirstReadingAfterAResumeIsJudgedByTheRestoredPosition(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := finalOnlyConfig(t)
	first := startPartition(t, config, cluster.URLs())
	servedWithRecords(t, first, firstTrace, cluster.URLs()...)
	first.StopCleanly(t)
	second := startPartition(t, config, cluster.URLs())
	waittest.Eventually(t, "serving", second.Life.Served)
	second.StopCleanly(t)
	reading := second.readTail(t, cluster.URLs()[0])
	reading.Last = 0

	err := reporterOf(second.unit, clock.System{}).follow(reading)

	if !errors.Is(err, tail.ErrBeyondTail) {
		t.Errorf("follow = %v, want %v", err, tail.ErrBeyondTail)
	}
}

func TestAPositionTheFollowerRefusesIsReportedAsFailed(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	provisionPartition(t, config, cluster.URLs()...)
	served, _ := natsjstest.StreamInfo(t, cluster.URLs()[0], config.Options.Streams.Stream(0))
	foreign := served.Config
	foreign.Name, foreign.Subjects = config.Options.Streams.Stream(1), []string{config.Options.Streams.Subject(1)}
	if _, err := natsjstest.JetStream(t, cluster.URLs()[0]).CreateStream(t.Context(), foreign); err != nil {
		t.Fatalf("create %s: %v", foreign.Name, err)
	}
	run := newRun()
	conn, conns := connLayer(t, run, cluster.URLs()...)
	run.unit = run.newUnit(config, conns)
	watched := *config
	watched.Options.Streams.Partitions = 2
	tails := tailLayer(t, &watched, conns, run.unit.follow)
	run.launch(t, conn, run.unit.layer(), tails)
	run.followed(t)

	want, seen := []string{"p0/stream", "p1/position/failed"}, &strings.Builder{}
	waittest.EventuallyLogged(t, "only the position the follower refuses is reported, with its reason", func() bool {
		sample := &selfalert.Sample{
			Now: time.Now(),
		}
		tails.Sample(t.Context(), sample)
		labels := lo.Map(sample.Reads.Unread, func(unread selfalert.Measure, _ int) string {
			return unread.Partition
		})
		seen.Reset()
		seen.WriteString(strings.Join(labels, " "))
		return slices.Equal(labels, want)
	}, seen)
	run.StopCleanly(t)
}

func TestTheLagIsUnknownBeforeTheFirstReading(t *testing.T) {
	difftest.Assert(t, "lag", selfalert.Measure{
		AtMost: math.Inf(1),
	}, (&journalProgress{}).lag(reportedAt()))
}

func TestAPositionThatStandsAgesFromTheFirstReading(t *testing.T) {
	const sweep = 30 * time.Second
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	servedWithRecords(t, run, firstTrace, cluster.URLs()...)
	run.StopCleanly(t)
	reading := run.readTail(t, cluster.URLs()[0])
	reading.Last, reading.Messages, reading.AnsweredIn = reading.Last+5, reading.Messages+5, 0
	follower := reporterOf(run.unit, clock.System{})
	var stood []float64
	for range 3 {
		if err := follower.follow(reading); err != nil {
			t.Fatalf("follow: %v", err)
		}
		stood = append(stood, follower.journalProgress().lag(reading.TakenAt).AtLeast)
		later := *reading
		later.TakenAt, later.ServerTime = later.TakenAt.Add(sweep), later.ServerTime.Add(sweep)
		reading = &later
	}

	difftest.Assert(t, "seconds the lag has at least", []float64{0, 30, 60}, stood)
}

func judgedBy(t *testing.T, run *partitionRun, now time.Time) map[string]string {
	t.Helper()
	evaluator := selfalert.NewEvaluator(run.unit.config.alerts())
	sample := &selfalert.Sample{
		Now: now,
	}
	run.unit.sampleJournal(sample)
	evaluator.Evaluate(sample)
	return rolestacktest.AlertStates(t, evaluator, selfalert.CheckpointStale, selfalert.FeedLagHigh)
}

func (r *partitionRun) followedLater(t *testing.T, url string, waited time.Duration) {
	t.Helper()
	reading := r.readTail(t, url)
	reading.ServerTime = reading.ServerTime.Add(waited)
	if err := r.unit.follow(reading); err != nil {
		t.Fatalf("follow: %v", err)
	}
}

func TestAnIdleHealthyRestartIsOKAtOnce(t *testing.T) {
	t.Run("everything secured by the past life", func(t *testing.T) {
		cluster := rightstest.StartNATS(t, singleNode)
		config := finalOnlyConfig(t)
		first := startPartition(t, config, cluster.URLs())
		servedWithRecords(t, first, firstTrace, cluster.URLs()...)
		first.StopCleanly(t)

		second := startPartition(t, config, cluster.URLs())
		second.followed(t)
		second.followedLater(t, cluster.URLs()[0], time.Hour)

		difftest.Assert(t, "states of the first report", map[string]string{
			selfalert.CheckpointStale: "ok",
			selfalert.FeedLagHigh:     "ok",
		}, judgedBy(t, second, time.Now()))
		second.StopCleanly(t)
	})
	t.Run("a record that cannot be finished", func(t *testing.T) {
		cluster := rightstest.StartNATS(t, singleNode)
		config := integrationConfig(t)
		provisionPartition(t, config, cluster.URLs()...)
		appendBroken(t, cluster.URLs()...)
		proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
		proxy.Silence(deadLetterPrefix)
		run := launchPartition(t, config, []string{proxy.URL()})
		waittest.Eventually(t, "serving", run.Life.Served)
		waittest.EventuallyWithin(t, "stuck on the broken record", checkpointDeadline, func() bool {
			return !run.unit.feed.Stats().DeadLetterStalled.IsZero()
		})
		run.followed(t)
		run.followedLater(t, cluster.URLs()[0], 0)
		justWritten := judgedBy(t, run, time.Now())
		run.followedLater(t, cluster.URLs()[0], 70*time.Second)
		later := judgedBy(t, run, time.Now())

		difftest.Assert(t, "states of the record just written", map[string]string{
			selfalert.CheckpointStale: "ok",
			selfalert.FeedLagHigh:     "ok",
		}, justWritten)
		difftest.Assert(t, "states after 70 s", map[string]string{
			selfalert.CheckpointStale: "unknown",
			selfalert.FeedLagHigh:     "raised",
		}, later)
		proxy.Intercept(nil)
		run.StopCleanly(t)
	})
}

func TestADiscardOverAPurgedJournalStartsWithoutADoubt(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	config.Options.IdleAfter = time.Minute
	first := startPartition(t, config, cluster.URLs())
	waittest.Eventually(t, "serving", first.Life.Served)
	finishesOneMore(t, first, firstTrace, cluster.URLs()...)
	waittest.EventuallyWithin(t, "the journal is purged", checkpointDeadline, func() bool {
		return first.unit.feed.Stats().PurgedThrough > 0
	})
	first.StopCleanly(t)
	left := first.readTail(t, cluster.URLs()[0])
	difftest.Assert(t, "records left in the journal", uint64(0), left.Messages)
	config.Options.Limits.MaxNodes = changedMaxNodes
	refused := startPartition(t, config, cluster.URLs())
	rolestacktest.AssertCode(t, <-refused.Done, rolestack.ExitFailure, refused.Logs)
	config.Options.Recovery = discardTargetOf(t, refused)

	second := startPartition(t, config, cluster.URLs())
	second.followed(t)

	second.Logs.Event(t, eventCheckpointDiscarded)
	difftest.Assert(t, "the position the feed starts from", float64(left.Last), second.Logs.Event(t, eventFeedResumed)["after"])
	reading := second.readTail(t, cluster.URLs()[0])
	difftest.Assert(t, "the doubt of the position", error(nil), second.unit.follow(reading))
	groups := logtest.AttrValues(second.unit.progressGroups(nil))
	difftest.Assert(t, "records that wait", any(uint64(0)), valueOf(groups["feed"], "pending_records"))
	difftest.Assert(t, "states of the first report", map[string]string{
		selfalert.CheckpointStale: "ok",
		selfalert.FeedLagHigh:     "ok",
	}, judgedBy(t, second, time.Now()))

	purged := *reading
	purged.First, purged.Last = reading.Last+10, reading.Last+20
	if err := second.unit.follow(&purged); !errors.Is(err, tail.ErrRecordsGone) {
		t.Errorf("follow after a foreign purge = %v, want %v", err, tail.ErrRecordsGone)
	}
	finishesOneMore(t, second, secondTrace, cluster.URLs()...)
	second.StopCleanly(t)
	stamped := second.readTail(t, cluster.URLs()[0]).LastTime
	if since := second.unit.resumed.Builder.Continuity().Since; !since.Equal(stamped) {
		t.Errorf("the bound of the new life is %s, want the time the journal gave its only record, %s", since, stamped)
	}
	difftest.Assert(t, "records missing behind the start", uint64(0), second.unit.feed.Stats().SequenceGapRecords)
	difftest.Assert(t, "work of the new life after its final checkpoint", processing.CheckpointStats{
		AppliedThrough: left.Last + 1,
	}, second.unit.pipeline.CheckpointStats())
}

func TestTheLayerJudgesWhatItsOwnFollowerRead(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	config.Options.IdleAfter = time.Second
	provisionPartition(t, config, cluster.URLs()...)
	run := newRun()
	conn, conns := connLayer(t, run, cluster.URLs()...)
	config.Logger = logtest.Logger(run.Logs)
	layer, follow, err := ObservedLayer(config, conns, run.graph, run.Life)
	if err != nil {
		t.Fatalf("ObservedLayer: %v", err)
	}
	run.launch(t, conn, layer, tailLayer(t, config, conns, follow))
	waittest.Eventually(t, "serving", run.Life.Served)
	evaluator := selfalert.NewEvaluator(layer.Alerts)

	waittest.Eventually(t, "both alerts have a proof", func() bool {
		sample := &selfalert.Sample{
			Now: time.Now(),
		}
		layer.Sample(t.Context(), sample)
		evaluator.Evaluate(sample)
		states := rolestacktest.AlertStates(t, evaluator, selfalert.CheckpointStale, selfalert.FeedLagHigh)
		return states[selfalert.CheckpointStale] == "ok" && states[selfalert.FeedLagHigh] == "ok"
	})
	run.StopCleanly(t)
}

type observedSink struct {
	*checkpoint.Sink

	asked func()
}

func (s *observedSink) CommittedThrough() uint64 {
	s.asked()
	return s.Sink.CommittedThrough()
}

func TestProgressIsReadBeforeTheCheckpointThatFollowsIt(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	run := startPartition(t, integrationConfig(t), cluster.URLs())
	run.followed(t)
	run.StopCleanly(t)
	reporter := reporterOf(run.unit, clock.System{})
	sink := &observedSink{
		Sink:  run.unit.sink,
		asked: func() {},
	}
	built, err := processing.NewPipeline(run.unit.feed, run.unit.resumed.Builder, run.graph, sink, reporter.clock,
		run.unit.config.cadence())
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	reporter.pipeline = built
	before, after := &tail.Reading{}, &tail.Reading{}
	reporter.followed.Store(&followed{
		reading: before,
	})
	sink.asked = func() {
		reporter.followed.Store(&followed{
			reading: after,
		})
	}

	seen := reporter.work()

	if seen.progress.reading != before {
		t.Error("the progress was read after the checkpoint, want it read before")
	}
	if reporter.followed.Load().reading != after {
		t.Error("the checkpoint was not asked, want it asked by the report")
	}
}

func assertUnsecuredAge(t *testing.T, run *partitionRun, url string, written, startedWaiting time.Time) {
	t.Helper()
	if err := run.unit.follow(run.readTail(t, url)); err != nil {
		t.Fatalf("follow: %v", err)
	}
	now := time.Now()
	got := run.unsecured(now)
	if limit := now.Sub(startedWaiting).Seconds(); got.AtLeast <= 0 || got.AtLeast > limit {
		t.Errorf("unsecured at least %g s, want above 0 and at most the %g s since the record could be applied", got.AtLeast, limit)
	}
	if truth := now.Sub(written).Seconds(); got.AtMost < truth || !got.Known() {
		t.Errorf("unsecured at most %g s, want a bound not below the true age %g s", got.AtMost, truth)
	}
}

func TestTheFirstUnsecuredRecordKeepsItsAge(t *testing.T) {
	t.Run("earlier life", func(t *testing.T) {
		cluster := rightstest.StartNATS(t, singleNode)
		config := finalOnlyConfig(t)
		provisionPartition(t, config, cluster.URLs()...)
		appendSpan(t, firstTrace, cluster.URLs()...)
		written := time.Now()
		run := launchPartition(t, config, cluster.URLs())
		waittest.Eventually(t, "serving", run.Life.Served)
		waittest.EventuallyWithin(t, "the record is finished", checkpointDeadline, run.finishedThrough(1))

		assertUnsecuredAge(t, run, cluster.URLs()[0], written, written)

		run.StopCleanly(t)
		difftest.Assert(t, "unsecured after the final checkpoint", float64(0), run.unsecured(time.Now()).AtLeast)
	})
	t.Run("queued in this life", func(t *testing.T) {
		cluster := rightstest.StartNATS(t, singleNode)
		proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
		run := startPartitionThrough(t, integrationConfig(t), cluster, proxy)
		servedWithRecords(t, run, firstTrace, cluster.URLs()...)
		proxy.Silence(deadLetterPrefix)
		appendBroken(t, cluster.URLs()...)
		appendSpan(t, secondTrace, cluster.URLs()...)
		written := time.Now()
		waittest.EventuallyWithin(t, "stuck behind the broken record, the rest secured", checkpointDeadline, func() bool {
			stalled := !run.unit.feed.Stats().DeadLetterStalled.IsZero()
			return stalled && run.unit.pipeline.CheckpointStats().Unsecured.AppliedAt.IsZero()
		})
		queued := run.readTail(t, cluster.URLs()[0]).Last
		released := time.Now()
		proxy.Silence(checkpointStreams)
		waittest.EventuallyWithin(t, "the queue is finished", checkpointDeadline, run.finishedThrough(queued))

		assertUnsecuredAge(t, run, cluster.URLs()[0], written, released)

		proxy.Intercept(nil)
		run.StopCleanly(t)
	})
}

type heldUploads struct {
	run     *partitionRun
	proxy   *natsjstest.Proxy
	clock   *clocktest.Manual
	written *journal.Journal
	started time.Time
	records uint64
}

func (h *heldUploads) applyAt(t *testing.T, moment time.Duration) {
	t.Helper()
	h.clock.Set(h.started.Add(moment))
	h.records++
	appendTo(t, h.written, byte(h.records))
	waittest.EventuallyWithin(t, "the record is applied", checkpointDeadline, func() bool {
		return h.run.unit.pipeline.CheckpointStats().AppliedThrough >= h.records
	})
	h.clock.Set(h.started.Add(moment + h.firePeriod()))
	waittest.EventuallyWithin(t, "the record is finished", checkpointDeadline, h.run.finishedThrough(h.records))
}

func (h *heldUploads) firePeriod() time.Duration {
	return h.run.unit.config.Options.Limits.EarlyFirePeriod
}

func (h *heldUploads) uploadAt(t *testing.T, moment time.Duration) *natsjstest.HeldFrame {
	t.Helper()
	verdict, held := natsjstest.Hold()
	var begun atomic.Bool
	h.proxy.Intercept(func(frame *natsjstest.Frame) natsjstest.Verdict {
		if !strings.HasPrefix(frame.Subject, checkpointImages) {
			return natsjstest.Forward()
		}
		begun.Store(true)
		return verdict
	})
	h.clock.Set(h.started.Add(moment))
	waittest.EventuallyWithin(t, "an upload began", checkpointDeadline, begun.Load)
	return held
}

func (h *heldUploads) refusedAt(t *testing.T, moment time.Duration) {
	t.Helper()
	before := h.run.unit.store.Stats().Skipped["busy"]
	h.applyAt(t, moment)
	waittest.EventuallyWithin(t, "a checkpoint is refused beside the upload", checkpointDeadline, func() bool {
		return h.run.unit.store.Stats().Skipped["busy"] > before
	})
}

func (h *heldUploads) land(t *testing.T, held *natsjstest.HeldFrame, moment time.Duration) {
	t.Helper()
	before := h.run.unit.store.Stats()
	h.clock.Set(h.started.Add(moment))
	held.Release()
	waittest.EventuallyWithin(t, "the upload is committed and its slot is free", checkpointDeadline, func() bool {
		now := h.run.unit.store.Stats()
		return now.Committed > before.Committed && now.Cycles > before.Cycles
	})
}

func (h *heldUploads) judged(t *testing.T, moment time.Duration) string {
	t.Helper()
	now := h.started.Add(moment)
	h.clock.Set(now)
	if err := h.run.unit.follow(&tail.Reading{
		Created:    h.run.unit.feed.Created(),
		TakenAt:    now,
		ServerTime: now,
		First:      1,
		Last:       h.records,
		Messages:   h.records,
	}); err != nil {
		t.Fatalf("follow: %v", err)
	}
	return judgedBy(t, h.run, now)[selfalert.CheckpointStale]
}

func holdingUploads(t *testing.T, interval time.Duration) *heldUploads {
	t.Helper()
	cluster := rightstest.StartNATS(t, singleNode)
	config := integrationConfig(t)
	config.Options.CheckpointInterval = interval
	config.Options.IdleAfter = time.Hour
	config.Options.Limits.MaxSeries = manySeries
	uploads := &heldUploads{
		proxy:   natsjstest.StartProxy(t, cluster.URLs()[0]),
		started: time.Now(),
	}
	uploads.clock = clocktest.NewManual(uploads.started)
	uploads.run = startPartitionThrough(t, config, cluster, uploads.proxy, func(u *unit) {
		u.clock = uploads.clock
	})
	waittest.Eventually(t, "serving", uploads.run.Life.Served)
	uploads.proxy.Restamp(func([]byte) time.Time {
		return uploads.clock.Now()
	})
	uploads.written = openJournal(t, cluster.URLs()...)
	return uploads
}

func TestSlowUploadsOfAHealthyPartitionNeverLookStale(t *testing.T) {
	const (
		interval  = 20 * time.Second
		uploading = 25 * time.Second
	)
	uploads := holdingUploads(t, interval)
	cycle := uploads.run.unit.config.Options.Checkpoint(provisionEpoch).WorstCycle()
	if cycle < uploading {
		t.Fatalf("the config allows a cycle of %s, want at least the %s of this test", cycle, uploading)
	}

	uploads.applyAt(t, 0)
	first := uploads.uploadAt(t, interval)
	uploads.applyAt(t, interval+time.Second)
	uploads.refusedAt(t, 2*interval)
	refused := uploads.judged(t, 2*interval)
	uploads.land(t, first, interval+uploading)
	second := uploads.uploadAt(t, 3*interval+uploads.firePeriod())
	landing := 3*interval + uploading
	longest := uploads.run.unsecured(uploads.started.Add(landing)).AtLeast
	beforeLanding := uploads.judged(t, landing)
	uploads.land(t, second, landing)

	difftest.Assert(t, "seconds the first unsaved record waited", 64.0, longest)
	difftest.Assert(t, "states of "+selfalert.CheckpointStale, []string{"ok", "ok"}, []string{refused, beforeLanding})
	uploads.run.StopCleanly(t)
}
