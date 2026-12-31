package tokens

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	checkFailedEvent     = "tokens.check_failed"
	slowRereadEvent      = "tokens.slow_reread"
	checksOnAFrozenClock = 8
)

type warned struct {
	Reason     string
	Suppressed float64
	At         time.Duration
}

func warnings(t *testing.T, logs *logtest.Buffer, event string, began time.Time) []warned {
	t.Helper()
	var found []warned
	for _, record := range logs.All(t, event) {
		logged, err := time.Parse(time.RFC3339Nano, record["time"].(string))
		if err != nil {
			t.Fatalf("time: %v", err)
		}
		reason, _ := record["reason"].(string)
		suppressed, _ := record["suppressed"].(float64)
		found = append(found, warned{
			Reason:     reason,
			Suppressed: suppressed,
			At:         logged.Sub(began).Round(time.Second),
		})
	}
	return found
}

func startLogged(t *testing.T, w *world, logs *logtest.Buffer, clock clock) (*running, time.Time) {
	t.Helper()
	options := testOptions()
	options.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	options.Clock = clock
	directory, err := newDirectory(w.readState, w.readEntries, options)
	if err != nil {
		t.Fatalf("newDirectory: %v", err)
	}
	began := time.Now()
	if err := directory.load(t.Context()); err != nil {
		t.Fatalf("load: %v", err)
	}
	r := &running{
		directory: directory,
		done:      make(chan error, 1),
	}
	ctx, cancel := context.WithCancel(t.Context())
	r.cancel = cancel
	go func() {
		r.done <- directory.Run(ctx)
	}()
	t.Cleanup(func() {
		r.stop(t)
	})
	return r, began
}

func TestFailedChecksWarnOncePerReasonPerInterval(t *testing.T) {
	tests := []struct {
		name string
		args []error
		want []warned
	}{
		{
			name: "one reason repeating every retry",
			args: slices.Repeat([]error{natsjs.ErrNoLeader}, 12),
			want: []warned{
				{
					Reason: "leaderless",
					At:     15 * time.Second,
				},
				{
					Reason:     "leaderless",
					Suppressed: 4,
					At:         25 * time.Second,
				},
				{
					Reason:     "leaderless",
					Suppressed: 4,
					At:         35 * time.Second,
				},
			},
		},
		{
			name: "each reason has its own interval",
			args: []error{natsjs.ErrNoLeader, natsjs.ErrNoQuorum, ErrBucketDrift, errLostCheck, natsjs.ErrNoLeader, natsjs.ErrNoQuorum},
			want: []warned{
				{
					Reason: "leaderless",
					At:     15 * time.Second,
				},
				{
					Reason: "quorumless",
					At:     17 * time.Second,
				},
				{
					Reason: "drifted",
					At:     19 * time.Second,
				},
				{
					Reason: "unavailable",
					At:     21 * time.Second,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, _ := seeded(t, 1)
				w.change(func(w *world) {
					w.stateFault = slices.Clone(tt.args)
				})
				logs := &logtest.Buffer{}
				_, began := startLogged(t, w, logs, wallclock.System{})
				time.Sleep(reload + time.Duration(len(tt.args))*retryEvery + reload)
				synctest.Wait()
				if diff := gocmp.Diff(tt.want, warnings(t, logs, checkFailedEvent, began)); diff != "" {
					t.Errorf("check failure warnings (-want +got):\n%s", diff)
				}
			})
		})
	}
}

type recovery struct {
	Suppressed map[string]any
	At         time.Duration
}

func recoveries(t *testing.T, logs *logtest.Buffer, began time.Time) []recovery {
	t.Helper()
	var found []recovery
	for _, record := range logs.All(t, "tokens.check_recovered") {
		logged, err := time.Parse(time.RFC3339Nano, record["time"].(string))
		if err != nil {
			t.Fatalf("time: %v", err)
		}
		suppressed, _ := record["suppressed"].(map[string]any)
		found = append(found, recovery{
			Suppressed: suppressed,
			At:         logged.Sub(began).Round(time.Second),
		})
	}
	return found
}

func TestTheFirstFreshCheckReportsTheSuppressedFailures(t *testing.T) {
	type args struct {
		faults []error
		issued bool
	}
	tests := []struct {
		name string
		args args
		want []recovery
	}{
		{
			name: "one reason repeating every retry",
			args: args{
				faults: slices.Repeat([]error{natsjs.ErrNoLeader}, 12),
			},
			want: []recovery{
				{
					Suppressed: map[string]any{
						"leaderless": float64(1),
					},
					At: 39 * time.Second,
				},
			},
		},
		{
			name: "a grant issued during the failures",
			args: args{
				faults: slices.Repeat([]error{natsjs.ErrNoLeader}, 12),
				issued: true,
			},
			want: []recovery{
				{
					Suppressed: map[string]any{
						"leaderless": float64(1),
					},
					At: 39 * time.Second,
				},
			},
		},
		{
			name: "each reason has its own interval",
			args: args{
				faults: []error{natsjs.ErrNoLeader, natsjs.ErrNoQuorum, ErrBucketDrift, errLostCheck, natsjs.ErrNoLeader, natsjs.ErrNoQuorum},
			},
			want: []recovery{
				{
					Suppressed: map[string]any{
						"leaderless": float64(1),
						"quorumless": float64(1),
					},
					At: 27 * time.Second,
				},
			},
		},
		{
			name: "every failure warned",
			args: args{
				faults: []error{natsjs.ErrNoLeader},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, _ := seeded(t, 1)
				w.change(func(w *world) {
					w.stateFault = slices.Clone(tt.args.faults)
				})
				logs := &logtest.Buffer{}
				r, began := startLogged(t, w, logs, wallclock.System{})
				issued := testGrant(t, 2)
				if tt.args.issued {
					w.issue(&issued)
				}
				time.Sleep(reload + time.Duration(len(tt.args.faults))*retryEvery + 2*reload)
				synctest.Wait()
				if diff := gocmp.Diff([]any{tt.want, tt.args.issued}, []any{
					recoveries(t, logs, began),
					r.has(issued.ID),
				}); diff != "" {
					t.Errorf("recoveries and the issued grant (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheDirectoryKeepsTimeByItsOwnClock(t *testing.T) {
	type want struct {
		Warnings  int
		Reason    any
		Checks    uint64
		CheckedAt bool
	}
	tests := []struct {
		name string
		args time.Duration
		want want
	}{
		{
			name: "a clock an hour behind",
			args: -epochOffset,
			want: want{
				Warnings:  1,
				Reason:    "leaderless",
				Checks:    7,
				CheckedAt: true,
			},
		},
		{
			name: "a clock an hour ahead",
			args: epochOffset,
			want: want{
				Warnings:  1,
				Reason:    "leaderless",
				Checks:    7,
				CheckedAt: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, _ := seeded(t, 1)
				w.change(func(w *world) {
					w.stateFault = slices.Repeat([]error{natsjs.ErrNoLeader}, 6)
					w.parkAfter = checksOnAFrozenClock
					w.unpark = make(chan struct{})
				})
				logs := &logtest.Buffer{}
				frozen := time.Now().Add(tt.args)
				r, _ := startLogged(t, w, logs, clocktest.Fixed{
					At: frozen,
				})
				t.Cleanup(func() {
					close(w.unpark)
				})
				time.Sleep(reload + 6*retryEvery + reload/2)
				synctest.Wait()

				warned := append(logs.All(t, checkFailedEvent), map[string]any{})
				if diff := gocmp.Diff(tt.want, want{
					Warnings:  len(warned) - 1,
					Reason:    warned[0]["reason"],
					Checks:    r.directory.Stats().Checks,
					CheckedAt: r.directory.Snapshot(t.Context()).CheckedAt.Equal(frozen),
				}); diff != "" {
					t.Errorf("a directory on a frozen clock (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestTheFirstLoadLogsTheBucketEpoch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _ := seeded(t, 2)
		logs := &logtest.Buffer{}
		startLogged(t, w, logs, wallclock.System{})

		epochs := logs.All(t, "tokens.bucket_epoch")
		if len(epochs) != 1 {
			t.Fatalf("bucket epoch logged %d times, want once", len(epochs))
		}
		created, err := time.Parse(time.RFC3339Nano, epochs[0]["created"].(string))
		if err != nil {
			t.Fatalf("created: %v", err)
		}
		got := []any{
			created.Equal(w.created),
			epochs[0]["last_sequence"],
		}
		if diff := gocmp.Diff([]any{true, float64(2)}, got); diff != "" {
			t.Errorf("bucket epoch (-want +got):\n%s", diff)
		}
	})
}

func TestASlowRereadWarnsWithItsTimeInSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _ := seeded(t, 1)
		w.rereadDelay = 3 * time.Second
		logs := &logtest.Buffer{}

		startLogged(t, w, logs, wallclock.System{})

		difftest.Assert(t, "warnings of a slow reread", []map[string]any{
			{
				"level":          logtest.LevelWarn,
				"took_seconds":   float64(3),
				"budget_seconds": float64(5),
			},
		}, logtest.Picked(logs.All(t, slowRereadEvent), "level", "took_seconds", "budget_seconds"))
	})
}

func TestRepeatedSlowRereadsWarnOncePerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _ := seeded(t, 1)
		logs := &logtest.Buffer{}
		_, began := startLogged(t, w, logs, wallclock.System{})
		w.issue(new(testGrant(t, 2)))
		w.change(func(w *world) {
			w.rereadDelay = rereadTime
		})

		time.Sleep(reload + 3*(rereadTime+retryEvery))
		synctest.Wait()

		difftest.Assert(t, "warnings of three slow rereads", []warned{
			{
				At: 20 * time.Second,
			},
			{
				Suppressed: 1,
				At:         34 * time.Second,
			},
		}, warnings(t, logs, slowRereadEvent, began))
	})
}

func TestAChangedNumberOfInvalidEntriesWarnsOnceWithTenNamesAtMost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _ := seeded(t, 1)
		w.invalid = []string{"a"}
		logs := &logtest.Buffer{}
		startLogged(t, w, logs, wallclock.System{})
		time.Sleep(time.Second)

		for index, invalid := range [][]string{{"a"}, strings.Split("abcdefghijkl", ""), {}} {
			issued := testGrant(t, byte(index+2))
			w.issue(&issued)
			w.change(func(w *world) {
				w.invalid = invalid
			})
			time.Sleep(reload)
		}

		difftest.Assert(t, "warnings of invalid entries", []map[string]any{
			{
				"level":   logtest.LevelWarn,
				"was":     float64(0),
				"invalid": float64(1),
				"entries": []any{"a"},
			},
			{
				"level":   logtest.LevelWarn,
				"was":     float64(1),
				"invalid": float64(12),
				"entries": []any{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"},
			},
			{
				"level":   logtest.LevelWarn,
				"was":     float64(12),
				"invalid": float64(0),
				"entries": []any{},
			},
		}, logtest.Picked(logs.All(t, "tokens.invalid_entries_changed"), "level", "was", "invalid", "entries"))
	})
}
