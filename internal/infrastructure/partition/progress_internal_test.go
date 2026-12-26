package partition

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	checkpointImages  = "$O.checkpoints_p0.C."
	deadLetterPrefix  = "dlq."
	checkpointStreams = "$O.checkpoints"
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
	return r.unit.journalProgress().unsecured(now, r.unit.pipeline.CheckpointStats().Unsecured)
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
			follower.resumed.Staked.After.Sequence = 1
			changed := *reading
			tt.change(&changed)

			err := follower.follow(&changed)

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("follow = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "the reading is kept", tt.want, follower.followed.Load() != nil)
		})
	}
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
	reading.Last, reading.Messages = reading.Last+5, reading.Messages+5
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
		states := map[string]map[string]string{}
		for name, waited := range map[string]time.Duration{
			"just written": 0,
			"after 70 s":   70 * time.Second,
		} {
			run.followedLater(t, cluster.URLs()[0], waited)
			states[name] = judgedBy(t, run, time.Now())
		}

		difftest.Assert(t, "states while the record waits", map[string]map[string]string{
			"just written": {
				selfalert.CheckpointStale: "ok",
				selfalert.FeedLagHigh:     "ok",
			},
			"after 70 s": {
				selfalert.CheckpointStale: "unknown",
				selfalert.FeedLagHigh:     "raised",
			},
		}, states)
		proxy.Intercept(nil)
		run.StopCleanly(t)
	})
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

func healthyWait(config *Config, cycle time.Duration) time.Duration {
	const scale = 1_000
	options := &config.Options
	return processing.LongestUnsecured(scale*options.CheckpointInterval, scale*options.Limits.EarlyFirePeriod, scale*cycle) / scale
}

type slowUploads struct {
	lasting time.Duration
	begun   chan *heldUpload
	current *heldUpload
}

type heldUpload struct {
	frame *natsjstest.HeldFrame
	since time.Time
}

func (s *slowUploads) intercept(frame *natsjstest.Frame) natsjstest.Verdict {
	if !strings.HasPrefix(frame.Subject, checkpointImages) {
		return natsjstest.Forward()
	}
	verdict, held := natsjstest.Hold()
	s.begun <- &heldUpload{
		frame: held,
		since: time.Now(),
	}
	return verdict
}

func (s *slowUploads) releaseDue() {
	if s.current == nil {
		select {
		case s.current = <-s.begun:
		default:
			return
		}
	}
	if time.Since(s.current.since) >= s.lasting {
		s.current.frame.Release()
		s.current = nil
	}
}

func (s *slowUploads) releaseAll() {
	s.lasting = 0
	s.releaseDue()
	for len(s.begun) > 0 {
		s.releaseDue()
	}
}

func TestSlowUploadsOfAHealthyPartitionNeverLookStale(t *testing.T) {
	const (
		uploadHeld  = 2500 * time.Millisecond
		slowCycle   = uploadHeld + time.Second
		commits     = 3
		traces      = 200
		seenCommits = time.Minute
		mostHeld    = 64
	)
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	config := integrationConfig(t)
	run := startPartitionThrough(t, config, cluster, proxy)
	waittest.Eventually(t, "serving", run.Life.Served)
	uploads := &slowUploads{
		lasting: uploadHeld,
		begun:   make(chan *heldUpload, mostHeld),
	}
	proxy.Intercept(uploads.intercept)
	written := openJournal(t, cluster.URLs()...)
	longest, trace := 0.0, 0
	waittest.EventuallyWithin(t, "commits of slow uploads", seenCommits, func() bool {
		uploads.releaseDue()
		appendTo(t, written, byte(trace%traces+1))
		trace++
		longest = max(longest, run.unsecured(time.Now()).AtLeast)
		return run.unit.store.Stats().Committed >= commits
	})
	if err := written.Close(t.Context()); err != nil {
		t.Fatalf("close journal: %v", err)
	}

	bound := healthyWait(config, slowCycle).Seconds()
	t.Logf("the longest unsecured work waited %.2f s, the rule allows %.2f s", longest, bound)
	if longest > bound {
		t.Errorf("the longest unsecured work waited %.2f s, want at most %.2f s", longest, bound)
	}
	proxy.Intercept(nil)
	uploads.releaseAll()
	run.StopCleanly(t)
}
