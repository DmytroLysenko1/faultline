package tail_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tail"
)

type visit struct {
	at       time.Duration
	answered time.Duration
	skew     time.Duration
	first    uint64
	last     uint64
	position uint64
}

func (v *visit) reading() *tail.Reading {
	return &tail.Reading{
		TakenAt:    at(v.at),
		AnsweredIn: v.answered,
		ServerTime: at(v.at + v.answered + v.skew),
		First:      v.first,
		Last:       v.last,
		LastTime:   at(v.at),
		Messages:   v.last + 1 - v.first,
	}
}

func TestStandingProvesOnlyWhatWasSeen(t *testing.T) {
	const restored = 5
	type want struct {
		Doubt error
		Lag   selfalert.Measure
	}
	tests := []struct {
		name    string
		args    []visit
		waiting time.Time
		want    want
	}{
		{
			name: "first seen behind the tail proves no time",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(0),
			},
		},
		{
			name: "seen behind twice proves the time between the two",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
				{
					at:       60 * time.Second,
					first:    1,
					last:     30,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(60),
			},
		},
		{
			name: "a slow first answer proves nothing about the time before it",
			args: []visit{
				{
					answered: 2 * time.Second,
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(28),
			},
		},
		{
			name: "a slow second answer proves the time up to its question only",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					answered: 2 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(30),
			},
		},
		{
			name: "a new leader whose clock is ahead adds no time",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       5 * time.Second,
					skew:     31 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(5),
			},
		},
		{
			name: "a new leader whose clock is behind takes no time away",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					skew:     -31 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(30),
			},
		},
		{
			name: "our own clock steps back",
			args: []visit{
				{
					at:       time.Minute,
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(0),
			},
		},
		{
			name: "a position that moved starts again",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 5,
				},
				{
					at:       30 * time.Second,
					first:    1,
					last:     20,
					position: 8,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(0),
			},
		},
		{
			name: "a position that stood at the tail before starts at the first reading behind it",
			args: []visit{
				{
					first:    1,
					last:     5,
					position: 5,
				},
				{
					at:       30 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
				{
					at:       60 * time.Second,
					first:    1,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.AtLeast(30),
			},
		},
		{
			name: "everything finished",
			args: []visit{
				{
					first:    1,
					last:     5,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.Within(0, reportAfter),
			},
		},
		{
			name: "a finished position beyond the tail is a doubt and not a zero",
			args: []visit{
				{
					first:    1,
					last:     4,
					position: 5,
				},
			},
			want: want{
				Doubt: tail.ErrBeyondTail,
				Lag:   selfalert.AtLeast(0),
			},
		},
		{
			name: "a position that ran ahead of the reading it is compared with is no doubt",
			args: []visit{
				{
					first:    1,
					last:     10,
					position: 12,
				},
			},
			want: want{
				Lag: selfalert.Within(0, reportAfter),
			},
		},
		{
			name: "records removed right behind the position",
			args: []visit{
				{
					first:    7,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Doubt: tail.ErrRecordsGone,
				Lag:   selfalert.AtLeast(0),
			},
		},
		{
			name: "a stream emptied behind the position",
			args: []visit{
				{
					first:    21,
					last:     20,
					position: 5,
				},
			},
			want: want{
				Doubt: tail.ErrRecordsGone,
				Lag:   selfalert.AtLeast(0),
			},
		},
		{
			name: "a record in hand keeps its proven wait beside a doubt and loses the upper bound",
			args: []visit{
				{
					at:       60 * time.Second,
					first:    7,
					last:     20,
					position: 5,
				},
			},
			waiting: at(20 * time.Second),
			want: want{
				Doubt: tail.ErrRecordsGone,
				Lag:   selfalert.AtLeast(40),
			},
		},
		{
			name: "a stream purged up to the position",
			args: []visit{
				{
					first:    6,
					last:     5,
					position: 5,
				},
			},
			want: want{
				Lag: selfalert.Within(0, reportAfter),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			standing := tail.StandingAt(restored)
			for _, seen := range tt.args {
				standing = standing.After(seen.reading(), seen.position)
			}
			last := tt.args[len(tt.args)-1]
			got := want{
				Doubt: standing.Doubt,
				Lag: standing.Lag(at(last.at+reportAfter), last.reading(), &tail.Progress{
					ReadThrough:     last.position,
					FinishedThrough: last.position,
					WaitingSince:    tt.waiting,
				}),
			}
			if !errors.Is(got.Doubt, tt.want.Doubt) {
				t.Errorf("doubt = %v, want %v", got.Doubt, tt.want.Doubt)
			}
			if diff := cmp.Diff(tt.want.Lag, got.Lag); diff != "" {
				t.Errorf("lag (-want +got):\n%s", diff)
			}
		})
	}
}
