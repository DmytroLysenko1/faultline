package natsunit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/heaptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const mostPartitions = 256

type streamAnswer func(ctx context.Context, partition uint16) (*tail.Reading, error)

type scriptedReads struct {
	answer streamAnswer
	asked  []uint16
}

func (s *scriptedReads) Stream(ctx context.Context, partition uint16) (*tail.Reading, error) {
	s.asked = append(s.asked, partition)
	return s.answer(ctx, partition)
}

func neverAnswers(ctx context.Context, _ uint16) (*tail.Reading, error) {
	return natsjstest.Unanswered[*tail.Reading](ctx)
}

func answersWith(source timeSource) streamAnswer {
	return func(context.Context, uint16) (*tail.Reading, error) {
		return quietReading(source), nil
	}
}

func answersFromItsOwnLeader(_ context.Context, partition uint16) (*tail.Reading, error) {
	reading := quietReading(clock.System{})
	reading.Leader = fmt.Sprintf("faultline-nats-%d.faultline-nats", partition)
	return reading, nil
}

func answersReading(reading *tail.Reading) streamAnswer {
	return func(context.Context, uint16) (*tail.Reading, error) {
		return reading, nil
	}
}

func refusesWith(err error) streamAnswer {
	return func(context.Context, uint16) (*tail.Reading, error) {
		return nil, err
	}
}

func quietReading(source timeSource) *tail.Reading {
	now := source.Now()
	return &tail.Reading{
		TakenAt:    now,
		ServerTime: now,
		First:      1,
		Last:       10,
		FirstTime:  now.Add(-time.Minute),
		LastTime:   now.Add(-time.Second),
		Messages:   10,
		Bytes:      250,
		MaxBytes:   1_000,
		Leader:     "n0",
	}
}

func followsQuietly(*tail.Reading) error {
	return nil
}

func dutiesOf(role string) rights.Duties {
	duties, err := rights.RoleDuties(role)
	if err != nil {
		panic(err)
	}
	return duties
}

func followOf(duties rights.Duties) func(*tail.Reading) error {
	if duties.HoldsPartition {
		return followsQuietly
	}
	return nil
}

func tailsOf(role string, partitions int, source timeSource, answer streamAnswer) (*tails, *scriptedReads) {
	topology := rightstest.Topology()
	topology.Partitions = partitions
	duties := dutiesOf(role)
	reads := &scriptedReads{
		answer: answer,
	}
	watch := newTails(&Conns{
		role: role,
	}, &TailConfig{
		Streams: topology,
		Clock:   source,
		Follow:  followOf(duties),
	}, duties)
	watch.reads, watch.started = reads, source.Now()
	return watch, reads
}

func sampledBy(t *testing.T, watch *tails, now time.Time) *selfalert.Sample {
	t.Helper()
	sample := &selfalert.Sample{
		Now: now,
	}
	watch.sample(t.Context(), sample)
	return sample
}

func labelsOf(measures []selfalert.Measure) []string {
	var labels []string
	for _, measure := range measures {
		labels = append(labels, measure.Partition)
	}
	return labels
}

func TestTheConnectionNamesTheRole(t *testing.T) {
	const withFollow, withoutFollow = true, false
	tests := []struct {
		name    string
		role    string
		follows bool
		want    []selfalert.Alert
		wantErr error
	}{
		{
			name:    "ingester without follow",
			role:    rights.IngesterName,
			follows: withoutFollow,
			want: []selfalert.Alert{
				{
					Event: selfalert.NATSStateUnread,
				},
				{
					Event: selfalert.StreamNearFull,
				},
			},
		},
		{
			name:    "ingester with follow",
			role:    rights.IngesterName,
			follows: withFollow,
			wantErr: ErrFollowMismatch,
		},
		{
			name:    "processor with follow",
			role:    rights.ProcessorName,
			follows: withFollow,
			want: []selfalert.Alert{
				{
					Event: selfalert.NATSStateUnread,
				},
			},
		},
		{
			name:    "processor without follow",
			role:    rights.ProcessorName,
			follows: withoutFollow,
			wantErr: ErrFollowMismatch,
		},
		{
			name:    "all with follow",
			role:    rights.AllName,
			follows: withFollow,
			want: []selfalert.Alert{
				{
					Event: selfalert.NATSStateUnread,
				},
				{
					Event: selfalert.StreamNearFull,
				},
			},
		},
		{
			name:    "all without follow",
			role:    rights.AllName,
			follows: withoutFollow,
			wantErr: ErrFollowMismatch,
		},
		{
			name:    "a role with a typing mistake",
			role:    "procesor",
			follows: withFollow,
			wantErr: rights.ErrUnknownRole,
		},
		{
			name:    "a user that runs no role",
			role:    rights.ProvisionerName,
			follows: withFollow,
			wantErr: rights.ErrUnknownRole,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &TailConfig{
				Streams: rightstest.Topology(),
				Clock:   clock.System{},
			}
			if tt.follows {
				config.Follow = followsQuietly
			}

			layer, err := TailLayer(&Conns{
				role: tt.role,
			}, config)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("TailLayer = %v, want %v", err, tt.wantErr)
			}
			alerts := selfalert.NewEvaluator(layer.Alerts).Alerts()
			if diff := cmp.Diff(tt.want, alerts, emptyIsNil()); diff != "" {
				t.Errorf("alerts of the layer (-want +got):\n%s", diff)
			}
		})
	}
}

func emptyIsNil() cmp.Option {
	return cmp.FilterValues(func(one, other []selfalert.Alert) bool {
		return len(one) == 0 && len(other) == 0
	}, cmp.Ignore())
}

type sweepSeen struct {
	Took      time.Duration
	Calls     int
	FirstNext uint16
}

func TestASweepEndsInTimeAndStartsElsewhereNext(t *testing.T) {
	tests := []struct {
		name       string
		partitions int
		takes      time.Duration
		want       sweepSeen
	}{
		{
			name:       "every partition answers",
			partitions: mostPartitions,
			want: sweepSeen{
				Calls:     mostPartitions,
				FirstNext: 0,
			},
		},
		{
			name:       "slow answers end at the bound of the sweep",
			partitions: mostPartitions,
			takes:      1500 * time.Millisecond,
			want: sweepSeen{
				Took:      27 * time.Second,
				Calls:     18,
				FirstNext: 18,
			},
		},
		{
			name:       "a silent read ends at its own bound",
			partitions: 1,
			takes:      time.Hour,
			want: sweepSeen{
				Took:  2 * time.Second,
				Calls: 1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withSlowAnswers(t, tt.partitions, tt.takes, func(t *testing.T, watch *tails, reads *scriptedReads) {
				began := time.Now()

				watch.sweep(t.Context())

				got := sweepSeen{
					Took:  time.Since(began),
					Calls: len(reads.asked),
				}
				reads.asked = nil
				watch.sweep(t.Context())
				got.FirstNext = reads.asked[0]
				difftest.Assert(t, "the sweep", tt.want, got)
			})
		})
	}
}

func withSlowAnswers(
	t *testing.T,
	partitions int,
	takes time.Duration,
	check func(t *testing.T, watch *tails, reads *scriptedReads),
) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		watch, reads := tailsOf(rights.IngesterName, partitions, clock.System{},
			func(ctx context.Context, _ uint16) (*tail.Reading, error) {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(takes):
					return quietReading(clock.System{}), nil
				}
			})
		check(t, watch, reads)
	})
}

func TestSlowAnswersStarveNoPartition(t *testing.T) {
	const sweeps = 6
	tests := []struct {
		name       string
		partitions int
		takes      time.Duration
	}{
		{
			name:       "the last read of a sweep would end at its bound",
			partitions: 15,
			takes:      1900 * time.Millisecond,
		},
		{
			name:       "as many partitions as one sweep began to ask",
			partitions: 19,
			takes:      1500 * time.Millisecond,
		},
		{
			name:       "twice as many",
			partitions: 38,
			takes:      1500 * time.Millisecond,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withSlowAnswers(t, tt.partitions, tt.takes, func(t *testing.T, watch *tails, _ *scriptedReads) {
				for range sweeps {
					watch.sweep(t.Context())
				}

				var unread []string
				for _, current := range watch.partitions {
					if last := current.published.Load().stream; !last.usable() {
						unread = append(unread, last.label(current.label, sourceStream))
					}
				}
				difftest.Assert(t, "partitions without a reading", []string(nil), unread)
			})
		})
	}
}

func TestStopEndsASilentReadAndTheReportDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, reads := tailsOf(rights.AllName, 1, clock.System{}, neverAnswers)
		layer := watch.layer()
		began := time.Now()
		watch.watch(t.Context(), rolestacktest.Idle(), reads)
		synctest.Wait()

		layer.Refresh()
		layer.Refresh()
		layer.Sample(t.Context(), &selfalert.Sample{})
		groups := layer.StatsGroups(t.Context())
		stopping, cancel := context.WithTimeout(t.Context(), layer.StopBudget)
		defer cancel()
		err := layer.Unit.Stop(stopping)

		if err != nil {
			t.Errorf("Stop = %v, want nil", err)
		}
		difftest.Assert(t, "time of a report and a stop beside a silent read", time.Duration(0), time.Since(began))
		difftest.Assert(t, "groups before the first answer", map[string]any{
			"partition":     "p0",
			"stream_unread": "not_read_yet",
		}, groupValues(t, groups))
	})
}

func TestTheOwnStopIsNoFailureOfNATS(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, reads := tailsOf(rights.AllName, 1, clock.System{}, answersWith(clock.System{}))
		watch.sweep(t.Context())
		read := watch.partitions[0].published.Load().reading
		reads.answer = neverAnswers
		watch.watch(t.Context(), rolestacktest.Idle(), reads)
		synctest.Wait()

		if err := watch.Stop(t.Context()); err != nil {
			t.Errorf("Stop = %v, want nil", err)
		}
		synctest.Wait()

		last := watch.partitions[0].published.Load()
		difftest.Assert(t, "reasons after the stop", []unreadReason{reasonNone, reasonNone},
			[]unreadReason{last.stream.reason, last.position.reason})
		if read == nil || last.reading != read {
			t.Errorf("reading after the stop = %+v, want the one before it %+v", last.reading, read)
		}
	})
}

func TestAnAnswerThatCameWithTheStopCounts(t *testing.T) {
	stopping, stop := context.WithCancel(t.Context())
	watch, _ := tailsOf(rights.AllName, 1, clock.System{}, func(context.Context, uint16) (*tail.Reading, error) {
		stop()
		return quietReading(clock.System{}), nil
	})

	watch.sweep(stopping)

	last := watch.partitions[0].published.Load()
	difftest.Assert(t, "reasons after the answer", []unreadReason{reasonNone, reasonNone},
		[]unreadReason{last.stream.reason, last.position.reason})
}

func TestTheTailsEndOnlyWithTheirStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, reads := tailsOf(rights.IngesterName, 1, clock.System{}, answersWith(clock.System{}))
		starting, cancel := context.WithCancel(t.Context())
		watch.watch(starting, rolestacktest.Idle(), reads)
		synctest.Wait()

		cancel()
		watch.refresh()
		synctest.Wait()

		difftest.Assert(t, "reads after the end of the start", []uint16{0, 0}, reads.asked)
		if err := watch.Stop(t.Context()); err != nil {
			t.Errorf("Stop = %v, want nil", err)
		}
	})
}

func TestTheTailsStopBeforeTheyStart(t *testing.T) {
	watch, _ := tailsOf(rights.IngesterName, 1, clock.System{}, neverAnswers)
	if err := watch.Stop(t.Context()); err != nil {
		t.Errorf("Stop = %v, want nil", err)
	}
}

func TestMemoryAndReportDoNotGrowWithPartitions(t *testing.T) {
	const builds, sweeps, bytesPerPartition = 7, 6, 1_024
	filled := func(partitions int) *tails {
		watch, _ := tailsOf(rights.AllName, partitions, clock.System{}, answersFromItsOwnLeader)
		for range sweeps {
			watch.sweep(t.Context())
		}
		return watch
	}
	var grown []uint64
	for range builds {
		grown = append(grown, heaptest.Growth(func() any {
			return filled(mostPartitions)
		}))
	}
	slices.Sort(grown)
	perPartition := grown[len(grown)/2] / mostPartitions
	t.Logf("the tails keep %d B per partition", perPartition)
	if perPartition > bytesPerPartition {
		t.Errorf("the tails keep %d B per partition, want at most %d", perPartition, bytesPerPartition)
	}
	one, many := filled(1), filled(mostPartitions)
	fieldsOfOne, fieldsOfMany := groupValues(t, one.statsGroups(t.Context())), groupValues(t, many.statsGroups(t.Context()))
	difftest.Assert(t, "fields of the report", len(fieldsOfOne), len(fieldsOfMany))
	runtime.KeepAlive(many)
}

func groupValues(t *testing.T, groups []slog.Attr) map[string]any {
	t.Helper()
	if len(groups) != 1 || groups[0].Key != "stream" {
		t.Fatalf("groups = %v, want one group stream", groups)
	}
	values := map[string]any{}
	for _, attr := range groups[0].Value.Group() {
		values[attr.Key] = attr.Value.Any()
	}
	return values
}

func TestOneMissedReadIsNotAnAlert(t *testing.T) {
	const reports = 8
	tests := []struct {
		name   string
		missed int
		want   selfalert.State
	}{
		{
			name: "every read answered",
			want: selfalert.StateOK,
		},
		{
			name:   "one read missed",
			missed: 1,
			want:   selfalert.StateOK,
		},
		{
			name:   "two reads missed",
			missed: 2,
			want:   selfalert.StateRaised,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			watch, reads := tailsOf(rights.IngesterName, 1, watchClock, answersWith(watchClock))
			layer := watch.layer()
			evaluator := selfalert.NewEvaluator(layer.Alerts)
			worst := selfalert.StateUnknown
			for report := range reports {
				if report == reports-tt.missed {
					reads.answer = refusesWith(context.DeadlineExceeded)
				}
				watch.sweep(t.Context())
				watchClock.Advance(rolestack.RefreshAhead)
				sample := &selfalert.Sample{
					Now: watchClock.Now(),
				}
				layer.Sample(t.Context(), sample)
				evaluator.Evaluate(sample)
				worst = max(worst, evaluator.Alerts()[0].State)
				watchClock.Advance(rolestack.ReportInterval - rolestack.RefreshAhead)
			}
			difftest.Assert(t, "the worst state of "+selfalert.NATSStateUnread, tt.want, worst)
		})
	}
}

func TestTailsReadAtStartAndOnEveryAsk(t *testing.T) {
	tests := []struct {
		name   string
		role   string
		refuse bool
		want   []string
	}{
		{
			name: "a role with a partition follows every reading",
			role: rights.AllName,
			want: []string{"read p0", "follow", "read p0", "follow", "read p0", "follow"},
		},
		{
			name: "the ingester only reads",
			role: rights.IngesterName,
			want: []string{"read p0", "read p0", "read p0"},
		},
		{
			name:   "a refused reading is not followed",
			role:   rights.ProcessorName,
			refuse: true,
			want:   []string{"read p0", "read p0", "read p0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls []string
				watch, reads := tailsOf(tt.role, 1, clock.System{}, func(_ context.Context, partition uint16) (*tail.Reading, error) {
					calls = append(calls, "read "+natsjs.PartitionLabel(partition))
					if tt.refuse {
						return nil, natsjs.ErrNoQuorum
					}
					return quietReading(clock.System{}), nil
				})
				if watch.duties.HoldsPartition {
					watch.config.Follow = func(*tail.Reading) error {
						calls = append(calls, "follow")
						return nil
					}
				}
				watch.watch(t.Context(), rolestacktest.Idle(), reads)
				synctest.Wait()

				layer := watch.layer()
				for range 2 {
					layer.Refresh()
					synctest.Wait()
				}

				if err := watch.Stop(t.Context()); err != nil {
					t.Errorf("Stop = %v, want nil", err)
				}
				difftest.Assert(t, "calls", tt.want, calls)
			})
		})
	}
}

func TestAsksDuringASweepMakeOneMoreSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		answered := make(chan struct{})
		watch, reads := tailsOf(rights.IngesterName, 1, clock.System{}, func(context.Context, uint16) (*tail.Reading, error) {
			<-answered
			return quietReading(clock.System{}), nil
		})
		watch.watch(t.Context(), rolestacktest.Idle(), reads)
		synctest.Wait()

		for range 3 {
			watch.refresh()
		}
		close(answered)
		synctest.Wait()

		difftest.Assert(t, "reads", []uint16{0, 0}, reads.asked)
		if err := watch.Stop(t.Context()); err != nil {
			t.Errorf("Stop = %v, want nil", err)
		}
	})
}

func TestAStopThatTheSweepOutlivesIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		watch, reads := tailsOf(rights.IngesterName, 1, clock.System{}, answersWith(clock.System{}))
		watch.watch(t.Context(), rolestacktest.Returns(false, nil), reads)

		if err := watch.Stop(t.Context()); !errors.Is(err, ctxtime.ErrStepAbandoned) {
			t.Errorf("Stop = %v, want %v", err, ctxtime.ErrStepAbandoned)
		}
	})
}

func TestAReadIsOverForNATSBeforeTheNextOneBegins(t *testing.T) {
	var asked []context.Context
	var open int
	watch, _ := tailsOf(rights.IngesterName, 3, clock.System{}, func(ctx context.Context, _ uint16) (*tail.Reading, error) {
		for _, earlier := range asked {
			if earlier.Err() == nil {
				open++
			}
		}
		asked = append(asked, ctx)
		return quietReading(clock.System{}), nil
	})

	watch.sweep(t.Context())

	difftest.Assert(t, "reads begun", 3, len(asked))
	difftest.Assert(t, "earlier reads still open", 0, open)
}

type doubtSeen struct {
	Labels []string
	State  selfalert.State
	Worst  string
}

func TestARoleNamesItsOwnDoubt(t *testing.T) {
	tests := []struct {
		name   string
		role   string
		stream error
		follow error
		want   doubtSeen
	}{
		{
			name:   "all beyond the tail",
			role:   rights.AllName,
			follow: tail.ErrBeyondTail,
			want: doubtSeen{
				Labels: []string{"p0/position/position_beyond_tail"},
				State:  selfalert.StateRaised,
				Worst:  "p0/position/position_beyond_tail",
			},
		},
		{
			name:   "processor with records gone",
			role:   rights.ProcessorName,
			follow: tail.ErrRecordsGone,
			want: doubtSeen{
				Labels: []string{"p0/position/records_gone"},
				State:  selfalert.StateRaised,
				Worst:  "p0/position/records_gone",
			},
		},
		{
			name:   "processor without a journal reading",
			role:   rights.ProcessorName,
			stream: natsjs.ErrNoLeader,
			want: doubtSeen{
				Labels: []string{"p0/stream/no_leader"},
				State:  selfalert.StateRaised,
				Worst:  "p0/stream/no_leader",
			},
		},
		{
			name: "all without a doubt",
			role: rights.AllName,
			want: doubtSeen{
				Labels: []string{"p0/stream"},
				State:  selfalert.StateOK,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			watch, reads := tailsOf(tt.role, 1, watchClock, answersWith(watchClock))
			if tt.stream != nil {
				reads.answer = refusesWith(tt.stream)
			}
			watch.config.Follow = func(*tail.Reading) error {
				return tt.follow
			}
			evaluator := selfalert.NewEvaluator(selfalert.ReadRules(tail.FreshFor))
			got := doubtSeen{}
			for range 4 {
				watch.sweep(t.Context())
				sample := sampledBy(t, watch, watchClock.Now())
				got.Labels = labelsOf(sample.Reads.Unread)
				for _, line := range evaluator.Evaluate(sample) {
					got.Worst = line.Reading.Partition
				}
				watchClock.Advance(rolestack.ReportInterval)
			}
			got.State = evaluator.Alerts()[0].State
			difftest.Assert(t, "the doubt", tt.want, got)
		})
	}
}

func TestADoubtThatOutlivesTheReadingsNamesWhyTheyFail(t *testing.T) {
	watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
	watch, reads := tailsOf(rights.ProcessorName, 1, watchClock, answersWith(watchClock))
	watch.sweep(t.Context())
	watchClock.Advance(rolestack.ReportInterval)
	watch.config.Follow = func(*tail.Reading) error {
		return tail.ErrRecordsGone
	}
	watch.sweep(t.Context())
	watchClock.Advance(rolestack.ReportInterval)
	reads.answer = refusesWith(natsjs.ErrNoLeader)
	watch.sweep(t.Context())

	want := []selfalert.Measure{
		selfalert.Exactly((2 * rolestack.ReportInterval).Seconds()).Of("p0/position/no_leader"),
	}
	difftest.Assert(t, "the older silence with the reason of today", want, sampledBy(t, watch, watchClock.Now()).Reads.Unread)
}

func TestTheWorstPartitionIsNamed(t *testing.T) {
	fills := []int64{100, 800, 300}
	watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
	watch, _ := tailsOf(rights.IngesterName, len(fills), watchClock, func(_ context.Context, partition uint16) (*tail.Reading, error) {
		reading := quietReading(watchClock)
		reading.Bytes = fills[partition]
		return reading, nil
	})

	watch.sweep(t.Context())

	sample := sampledBy(t, watch, watchClock.Now())
	difftest.Assert(t, "fills", []selfalert.Measure{
		{
			AtLeast:   0.1,
			AtMost:    0.1,
			Partition: "p0",
		},
		{
			AtLeast:   0.8,
			AtMost:    0.8,
			Partition: "p1",
		},
		{
			AtLeast:   0.3,
			AtMost:    0.3,
			Partition: "p2",
		},
	}, sample.Stream.Fills)
	named := groupValues(t, watch.statsGroups(t.Context()))
	difftest.Assert(t, "partition and fill of the group", []any{"p1", 0.8}, []any{named["partition"], named["fill"]})
}

func TestASilentControlConnectionProvesNothing(t *testing.T) {
	tests := []struct {
		name        string
		counters    linkCounters
		answer      func(source timeSource) streamAnswer
		silence     time.Duration
		wantWrites  *selfalert.Writes
		wantOpening *selfalert.WriteRights
	}{
		{
			name:        "an answer a minute old",
			answer:      answersWith,
			silence:     60 * time.Second,
			wantWrites:  &selfalert.Writes{},
			wantOpening: &selfalert.WriteRights{},
		},
		{
			name:    "an answer older than a minute",
			answer:  answersWith,
			silence: 61 * time.Second,
		},
		{
			name: "a refusal of the server is an answer",
			answer: func(timeSource) streamAnswer {
				return refusesWith(&jetstream.APIError{
					Code:        403,
					Description: "refused",
				})
			},
			wantWrites:  &selfalert.Writes{},
			wantOpening: &selfalert.WriteRights{},
		},
		{
			name: "a timeout is no answer",
			answer: func(timeSource) streamAnswer {
				return refusesWith(context.DeadlineExceeded)
			},
		},
		{
			name: "a lost connection is no answer",
			answer: func(timeSource) streamAnswer {
				return refusesWith(nats.ErrDisconnected)
			},
		},
		{
			name: "silence with a write open on another link",
			counters: linkCounters{
				writeNotDenied: 1,
			},
			answer:  answersWith,
			silence: 61 * time.Second,
			wantOpening: &selfalert.WriteRights{
				NotDenied: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			watch, _ := tailsOf(rights.IngesterName, 1, watchClock, tt.answer(watchClock))
			watch.source.conn = countedConn(tt.counters)
			watch.sweep(t.Context())
			watchClock.Advance(tt.silence)
			sample := &selfalert.Sample{
				Now: watchClock.Now(),
			}

			watch.source.sample(t.Context(), sample)

			difftest.Assert(t, "writes", tt.wantWrites, sample.Writes)
			difftest.Assert(t, "write rights", tt.wantOpening, sample.WriteRights)
		})
	}
}

func TestARaisedWriteAlertClearsAsLongAsNATSAnswers(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "the journal stream is missing",
			args: jetstream.ErrStreamNotFound,
			want: "ok",
		},
		{
			name: "the journal stream has no leader",
			args: natsjs.ErrNoLeader,
			want: "ok",
		},
		{
			name: "the journal stream has no quorum",
			args: natsjs.ErrNoQuorum,
			want: "ok",
		},
		{
			name: "the leader names no time",
			args: tail.ErrNoServerTime,
			want: "ok",
		},
		{
			name: "NATS does not answer",
			args: context.DeadlineExceeded,
			want: "raised",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watchClock := clocktest.NewManual(time.Unix(1_000_000, 0))
			watch, _ := tailsOf(rights.IngesterName, 1, watchClock, refusesWith(tt.args))
			watch.source.conn = countedConn(linkCounters{
				writeNotDenied: 1,
				streak:         natsjs.StaleStreak,
			})
			evaluator := selfalert.NewEvaluator(selfalert.WriteRules())
			report := func() {
				watch.sweep(t.Context())
				sample := &selfalert.Sample{
					Now: watchClock.Now(),
				}
				watch.source.sample(t.Context(), sample)
				evaluator.Evaluate(sample)
				watchClock.Advance(rolestack.ReportInterval)
			}
			report()
			difftest.Assert(t, "states of an open write", writeStates("raised"), writeStatesOf(t, evaluator))

			watch.source.conn = countedConn(linkCounters{})
			for range 3 {
				report()
			}

			difftest.Assert(t, "states of a closed write", writeStates(tt.want), writeStatesOf(t, evaluator))
		})
	}
}

func writeStates(state string) map[string]string {
	return map[string]string{
		selfalert.NATSWriteNotDenied:  state,
		selfalert.NATSWriteProbeStale: state,
	}
}

func writeStatesOf(t *testing.T, evaluator *selfalert.Evaluator) map[string]string {
	t.Helper()
	return rolestacktest.AlertStates(t, evaluator, selfalert.NATSWriteNotDenied, selfalert.NATSWriteProbeStale)
}

func TestACutOffNodeProvesNothing(t *testing.T) {
	const nodes = 3
	cluster := rightstest.StartNATS(t, nodes)
	topology := rightstest.Topology()
	topology.Replicas = nodes
	provisioner := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, cluster.URLs()...))
	if err := provisioner.EnsureTopology(t.Context(), topology); err != nil {
		t.Fatalf("EnsureTopology: %v", err)
	}
	leader := leaderNode(t, cluster, topology.Stream(0))
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.IngesterName, cluster.Servers[leader].ClientURL()))
	watchClock := &clocktest.Shifted{}
	watch, _ := tailsOf(rights.IngesterName, 1, watchClock, nil)
	js, err := conn.ControlJetStream()
	if err != nil {
		t.Fatalf("ControlJetStream: %v", err)
	}
	watch.reads = watch.readsThrough(js)
	watch.sweep(t.Context())
	difftest.Assert(t, "the stream before the cut", []string{"p0/stream"}, streamLabels(t, watch, watchClock.Now()))

	for node := range nodes {
		if node != leader {
			cluster.Stop(node)
		}
	}
	waittest.Eventually(t, "the cut off leader proves nothing", func() bool {
		watch.sweep(t.Context())
		return slices.Contains(streamLabels(t, watch, watchClock.Now()), "p0/stream/no_quorum")
	})

	watchClock.Shift(tail.FreshFor + time.Second)
	fills := sampledBy(t, watch, watchClock.Now()).Stream.Fills
	difftest.Assert(t, "the fill a minute later", []selfalert.Measure{
		{
			AtLeast:   0,
			AtMost:    math.Inf(1),
			Partition: "p0",
		},
	}, fills)
}

func streamLabels(t *testing.T, watch *tails, now time.Time) []string {
	t.Helper()
	return labelsOf(sampledBy(t, watch, now).Reads.Unread)
}

func leaderNode(t *testing.T, cluster *natsjstest.Cluster, stream string) int {
	t.Helper()
	info, found := natsjstest.StreamInfo(t, cluster.URLs()[0], stream)
	if !found {
		t.Fatalf("no stream %s", stream)
	}
	return natsjstest.NodeOf(t, info.Cluster.Leader)
}
