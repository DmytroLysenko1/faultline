package tokens

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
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
