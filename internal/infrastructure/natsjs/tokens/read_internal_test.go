package tokens

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestOnlyAnUnchangedBucketStateIsEqual(t *testing.T) {
	created := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	covered := bucketState{
		LastSeq:  9,
		FirstSeq: 4,
		Msgs:     3,
		Created:  created,
	}
	tests := []struct {
		name   string
		change func(s *bucketState)
		want   bool
	}{
		{
			name:   "nothing changed",
			change: func(*bucketState) {},
			want:   true,
		},
		{
			name: "the same creation time in another zone",
			change: func(s *bucketState) {
				s.Created = created.In(time.FixedZone("", 3600))
			},
			want: true,
		},
		{
			name: "a later last sequence",
			change: func(s *bucketState) {
				s.LastSeq = 10
			},
		},
		{
			name: "a later first sequence",
			change: func(s *bucketState) {
				s.FirstSeq = 5
			},
		},
		{
			name: "one message less",
			change: func(s *bucketState) {
				s.Msgs = 2
			},
		},
		{
			name: "created a second later",
			change: func(s *bucketState) {
				s.Created = created.Add(time.Second)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := covered
			tt.change(&state)
			if got := covered.equal(state); got != tt.want {
				t.Errorf("%+v equal to %+v = %t, want %t", covered, state, got, tt.want)
			}
		})
	}
}

func TestABucketIsReadOnlyFromALeaderWithAQuorum(t *testing.T) {
	const info = `{"config":{"num_replicas":3},"cluster":{"leader":"n0","replicas":[%s,%s]}}`
	const fresh, offline = `{"active":1000000000}`, `{"active":1000000000,"offline":true}`
	l := startLossy(t)
	reader := bucketReader{
		nc:     l.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	tests := []struct {
		name    string
		args    string
		wantErr error
	}{
		{
			name: "one peer of two answers",
			args: fmt.Sprintf(info, fresh, offline),
		},
		{
			name:    "no peer answers",
			args:    fmt.Sprintf(info, offline, offline),
			wantErr: natsjs.ErrNoQuorum,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l.proxy.Intercept(once(natsjstest.StreamInfoAPIPrefix, func() natsjstest.Verdict {
				return natsjstest.Answer([]byte(tt.args))
			}))

			if _, _, err := reader.readState(t.Context()); !errors.Is(err, tt.wantErr) {
				t.Errorf("readState = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

type concurrentReads struct {
	lock sync.Mutex
	now  int
	peak int
}

func (c *concurrentReads) begin() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.now++
	c.peak = max(c.peak, c.now)
}

func (c *concurrentReads) end() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.now--
}

type parallelRead struct {
	Grants  int
	Peak    int
	Running int
	Took    time.Duration
}

func TestAFullBucketIsReadEightKeysAtATime(t *testing.T) {
	subjects := slices.Sorted(maps.Keys(streamSubjects(0)))
	synctest.Test(t, func(t *testing.T) {
		var reads concurrentReads
		read := func(_ context.Context, subject string) (credential.Grant, bool, error) {
			reads.begin()
			defer reads.end()
			<-time.After(5 * time.Millisecond)
			id, err := idOf(subject)
			return credential.Grant{
				ID: id,
			}, true, err
		}
		started := time.Now()

		entries, err := collectEntries(t.Context(), subjects, read)

		if err != nil {
			t.Fatalf("collectEntries: %v", err)
		}
		difftest.Assert(t, "a read of 1024 keys, 5 ms each", parallelRead{
			Grants: 1024,
			Peak:   8,
			Took:   640 * time.Millisecond,
		}, parallelRead{
			Grants:  len(entries.Grants),
			Peak:    reads.peak,
			Running: reads.now,
			Took:    time.Since(started),
		})
	})
}

type stoppedRead struct {
	Failed  bool
	Grants  int
	Asked   int64
	Running int64
	Took    time.Duration
}

func TestTheFirstFailedKeyStopsTheOtherReads(t *testing.T) {
	subjects := slices.Sorted(maps.Keys(streamSubjects(0)))
	synctest.Test(t, func(t *testing.T) {
		var asked, running atomic.Int64
		read := func(ctx context.Context, subject string) (credential.Grant, bool, error) {
			if ctx.Err() != nil {
				return credential.Grant{}, false, ctx.Err()
			}
			asked.Add(1)
			defer running.Add(-1)
			running.Add(1)
			if subject == subjects[2] {
				<-time.After(time.Millisecond)
				return credential.Grant{}, false, natsjs.ErrNoLeader
			}
			<-ctx.Done()
			return credential.Grant{}, false, ctx.Err()
		}
		started := time.Now()

		entries, err := collectEntries(t.Context(), subjects, read)

		difftest.Assert(t, "a read whose third key fails", stoppedRead{
			Failed: true,
			Asked:  8,
			Took:   time.Millisecond,
		}, stoppedRead{
			Failed:  errors.Is(err, natsjs.ErrNoLeader),
			Grants:  len(entries.Grants),
			Asked:   asked.Load(),
			Running: running.Load(),
			Took:    time.Since(started),
		})
	})
}

func TestTheEntriesDoNotDependOnTheOrderOfTheAnswers(t *testing.T) {
	answeredAfter := map[string]time.Duration{
		"aaaaaaaaaaaa": 3 * time.Millisecond,
		"bbbbbbbbbbbb": 2 * time.Millisecond,
		"cccccccccccc": time.Millisecond,
	}
	subjects := []string{keyOf("aaaaaaaaaaaa"), keyOf("bbbbbbbbbbbb"), keyOf("cccccccccccc")}
	synctest.Test(t, func(t *testing.T) {
		read := func(_ context.Context, subject string) (credential.Grant, bool, error) {
			id, err := idOf(subject)
			if err != nil {
				return credential.Grant{}, false, err
			}
			<-time.After(answeredAfter[string(id)])
			if id == "bbbbbbbbbbbb" {
				return credential.Grant{
					ID: id,
				}, true, nil
			}
			return credential.Grant{}, false, errInvalidEntry
		}

		entries, err := collectEntries(t.Context(), subjects, read)

		if err != nil {
			t.Fatalf("collectEntries: %v", err)
		}
		difftest.Assert(t, "grants and invalid entries, the last key answered first", []any{
			[]credential.ID{"bbbbbbbbbbbb"},
			[]string{"aaaaaaaaaaaa", "cccccccccccc"},
		}, []any{
			slices.Collect(maps.Keys(entries.Grants)),
			entries.Invalid,
		})
	})
}

func TestAStopDuringTheReadIsNeverAShorterList(t *testing.T) {
	subjects := slices.Sorted(maps.Keys(streamSubjects(0)))
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 12*time.Millisecond)
		defer cancel()
		read := func(ctx context.Context, subject string) (credential.Grant, bool, error) {
			if ctx.Err() != nil {
				return credential.Grant{}, false, ctx.Err()
			}
			<-time.After(5 * time.Millisecond)
			id, err := idOf(subject)
			return credential.Grant{
				ID: id,
			}, true, err
		}

		entries, err := collectEntries(ctx, subjects, read)

		difftest.Assert(t, "deadline reported and no list", []any{true, 0}, []any{
			errors.Is(err, context.DeadlineExceeded),
			len(entries.Grants),
		})
	})
}
