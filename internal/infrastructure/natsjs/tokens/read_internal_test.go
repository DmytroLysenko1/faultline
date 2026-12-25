package tokens

import (
	"testing"
	"time"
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
