package tail_test

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

const (
	reportAfter  = 6 * time.Second
	floatDust    = 1e-6
	flowSeed     = 9
	randomFlows  = 3_000
	flowArrivals = 12 * time.Minute
	flowReports  = 11 * time.Minute
)

func TestLagIsTheAgeOfTheFirstRecordNotFinished(t *testing.T) {
	reading := &tail.Reading{
		TakenAt:    at(0),
		ServerTime: at(time.Hour),
		First:      1,
		Last:       10,
		LastTime:   at(time.Hour - 2*time.Second),
		Messages:   10,
	}
	tests := []struct {
		name string
		args tail.Progress
		now  time.Duration
		want selfalert.Measure
	}{
		{
			name: "everything up to the tail is finished",
			args: tail.Progress{
				ReadThrough:     10,
				ReadStamp:       at(time.Hour - 2*time.Second),
				FinishedThrough: 10,
			},
			now:  6 * time.Second,
			want: selfalert.Within(0, 6*time.Second),
		},
		{
			name: "a record read and not finished",
			args: tail.Progress{
				ReadThrough:     10,
				FinishedThrough: 3,
				WaitingSince:    at(time.Hour - 40*time.Second),
			},
			now:  6 * time.Second,
			want: selfalert.Within(40*time.Second, 46*time.Second),
		},
		{
			name: "one record left and it is the last of the stream",
			args: tail.Progress{
				ReadThrough:     9,
				ReadStamp:       at(time.Hour - 50*time.Second),
				FinishedThrough: 9,
			},
			now:  6 * time.Second,
			want: selfalert.Within(2*time.Second, 8*time.Second),
		},
		{
			name: "several records nobody read yet",
			args: tail.Progress{
				ReadThrough:     3,
				ReadStamp:       at(time.Hour - 50*time.Second),
				FinishedThrough: 3,
			},
			now:  6 * time.Second,
			want: selfalert.Within(0, 56*time.Second),
		},
		{
			name: "a reading past its limit proves nothing",
			args: tail.Progress{
				ReadThrough:     10,
				FinishedThrough: 10,
			},
			now:  61 * time.Second,
			want: selfalert.AtLeast(0),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tail.StandingAt(0).Lag(at(tt.now), reading, &tt.args)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("lag (-want +got):\n%s", diff)
			}
		})
	}
}

type flow struct {
	arrived  []time.Duration
	read     []time.Duration
	finished []time.Duration
}

func randomFlow(random *rand.Rand) *flow {
	upTo := func(limit time.Duration) time.Duration {
		return time.Duration(random.Int64N(int64(limit)))
	}
	sometimes := func(limit time.Duration) time.Duration {
		if random.IntN(15) > 0 {
			return 0
		}
		return upTo(limit)
	}
	made := &flow{}
	var arrived, read, finished time.Duration
	for arrived < flowArrivals {
		arrived += upTo(40*time.Second) + 1
		read = max(read, arrived) + upTo(200*time.Millisecond) + sometimes(3*time.Minute)
		finished = max(finished, read) + upTo(2*time.Second) + sometimes(2*time.Minute)
		made.arrived = append(made.arrived, arrived)
		made.read = append(made.read, read)
		made.finished = append(made.finished, finished)
	}
	return made
}

func countBy(times []time.Duration, limit time.Duration) uint64 {
	count := uint64(0)
	for _, each := range times {
		if each <= limit {
			count++
		}
	}
	return count
}

func (f *flow) reading(taken time.Duration) *tail.Reading {
	last := countBy(f.arrived, taken)
	found := &tail.Reading{
		TakenAt:    at(taken),
		ServerTime: at(taken),
		First:      1,
		Last:       last,
		Messages:   last,
	}
	if last > 0 {
		found.LastTime = at(f.arrived[last-1])
	}
	return found
}

func (f *flow) progress(now, restarted time.Duration) *tail.Progress {
	read, finished := countBy(f.read, now), countBy(f.finished, now)
	found := &tail.Progress{
		ReadThrough:     read,
		FinishedThrough: finished,
	}
	if read > finished {
		found.WaitingSince = at(f.arrived[finished])
	}
	if read > 0 && f.read[read-1] > restarted {
		found.ReadStamp = at(f.arrived[read-1])
	}
	return found
}

func (f *flow) lag(now time.Duration) float64 {
	finished := countBy(f.finished, now)
	if finished == countBy(f.arrived, now) {
		return 0
	}
	return (now - f.arrived[finished]).Seconds()
}

type judgedLags struct {
	wrong   []string
	judged  int
	proven  int
	overdue int
}

func (j *judgedLags) judge(what string, truth float64, got selfalert.Measure) {
	j.judged++
	if truth < got.AtLeast-floatDust || truth > got.AtMost+floatDust {
		j.wrong = append(j.wrong, fmt.Sprintf("%s: %.3f outside [%.3f, %.3f]", what, truth, got.AtLeast, got.AtMost))
	}
	if got.AtMost <= 30 {
		j.proven++
	}
	if got.AtLeast > 30 {
		j.overdue++
	}
}

func (j *judgedLags) follow(seed uint64) {
	random := rand.New(rand.NewPCG(seed, flowSeed))
	made := randomFlow(random)
	restarted := time.Duration(random.Int64N(int64(5 * time.Minute)))
	standing := tail.StandingAt(countBy(made.finished, restarted))
	var reading *tail.Reading
	for swept := restarted; swept < flowReports; swept += tail.SweepInterval {
		if random.IntN(6) > 0 {
			reading = made.reading(swept)
			standing = standing.After(reading, countBy(made.finished, swept))
		}
		now := swept + reportAfter
		got := standing.Lag(at(now), reading, made.progress(now, restarted))
		j.judge(fmt.Sprintf("seed %d at %s", seed, now), made.lag(now), got)
		if !reading.Fresh(at(now)) && got != selfalert.AtLeast(0) {
			j.wrong = append(j.wrong, fmt.Sprintf("seed %d at %s: an old reading still counts", seed, now))
		}
	}
}

func TestLagBoundsHoldTheTruth(t *testing.T) {
	var seen judgedLags
	for seed := range uint64(randomFlows) {
		seen.follow(seed)
	}
	if len(seen.wrong) > 0 {
		t.Errorf("%d of %d bounds miss the truth, the first: %s", len(seen.wrong), seen.judged, seen.wrong[0])
	}
	if seen.proven < seen.judged/2 || seen.overdue == 0 {
		t.Errorf("judged %d, within the limit %d, over it %d: the flows do not try both sides",
			seen.judged, seen.proven, seen.overdue)
	}
}
