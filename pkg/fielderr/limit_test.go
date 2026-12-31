package fielderr_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const fieldLimited fielderr.Name = "owner.Limited"

var errInvalidOwner = errors.New("invalid owner")

func TestALimitRefusesAValueOnEitherSideOfItsRange(t *testing.T) {
	tests := []struct {
		name    string
		args    func() error
		want    []string
		wantErr error
	}{
		{
			name: "a duration below the low bound",
			args: func() error {
				return fielderr.Durations(fieldLimited).Between(time.Second, time.Minute).Check(time.Second - time.Nanosecond)
			},
			want:    []string{"owner.Limited: 999.999999ms must not be below 1s"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a duration at the low bound",
			args: func() error {
				return fielderr.Durations(fieldLimited).Between(time.Second, time.Minute).Check(time.Second)
			},
		},
		{
			name: "a duration at the high bound",
			args: func() error {
				return fielderr.Durations(fieldLimited).Between(time.Second, time.Minute).Check(time.Minute)
			},
		},
		{
			name: "a duration above the high bound",
			args: func() error {
				return fielderr.Durations(fieldLimited).Between(time.Second, time.Minute).Check(time.Minute + time.Nanosecond)
			},
			want:    []string{"owner.Limited: 1m0.000000001s must not be above 1m0s"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a count below the low bound",
			args: func() error {
				return fielderr.Counts(fieldLimited).Between(1, 16).Check(0)
			},
			want:    []string{"owner.Limited: 0 must not be below 1"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a count above the high bound",
			args: func() error {
				return fielderr.Counts(fieldLimited).Between(1, 16).Check(17)
			},
			want:    []string{"owner.Limited: 17 must not be above 16"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a size below the low bound",
			args: func() error {
				return fielderr.Sizes(fieldLimited).Between(1<<20, 1<<30).Check(1<<20 - 1)
			},
			want:    []string{"owner.Limited: 1048575B must not be below 1MiB"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a size above the high bound",
			args: func() error {
				return fielderr.Sizes(fieldLimited).Between(1<<20, 1<<30).Check(2 << 30)
			},
			want:    []string{"owner.Limited: 2GiB must not be above 1GiB"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a positive limit refuses zero",
			args: func() error {
				return fielderr.Counts(fieldLimited).Positive().Check(0)
			},
			want:    []string{"owner.Limited: 0 must be positive"},
			wantErr: fielderr.ErrNotPositive,
		},
		{
			name: "a positive limit refuses a negative duration",
			args: func() error {
				return fielderr.Durations(fieldLimited).Positive().Check(-time.Second)
			},
			want:    []string{"owner.Limited: -1s must be positive"},
			wantErr: fielderr.ErrNotPositive,
		},
		{
			name: "a positive limit refuses nothing above zero",
			args: func() error {
				return fielderr.Counts(fieldLimited).Positive().Check(1)
			},
		},
		{
			name: "a positive limit names the high bound for a value above it",
			args: func() error {
				return fielderr.Counts(fieldLimited).Positive().AtMost(16).Check(17)
			},
			want:    []string{"owner.Limited: 17 must not be above 16"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a positive limit within a kind carries the kind",
			args: func() error {
				return fielderr.Counts(fieldLimited).Positive().Within(errInvalidOwner).Check(0)
			},
			want:    []string{"owner.Limited: 0 must be positive"},
			wantErr: errInvalidOwner,
		},
		{
			name: "a limit without bounds refuses no value",
			args: func() error {
				return errors.Join(
					fielderr.Counts(fieldLimited).Check(math.MinInt),
					fielderr.Counts(fieldLimited).Check(math.MaxInt),
				)
			},
		},
		{
			name: "a limit with only a low bound refuses nothing above it",
			args: func() error {
				return fielderr.Counts(fieldLimited).AtLeast(1).Check(math.MaxInt)
			},
		},
		{
			name: "a limit with only a low bound refuses a value below it",
			args: func() error {
				return fielderr.Counts(fieldLimited).AtLeast(1).Check(0)
			},
			want:    []string{"owner.Limited: 0 must not be below 1"},
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a limit with only a high bound refuses nothing below it",
			args: func() error {
				return fielderr.Counts(fieldLimited).AtMost(16).Check(math.MinInt)
			},
		},
		{
			name: "a limit with only a high bound refuses a value above it",
			args: func() error {
				return fielderr.Counts(fieldLimited).AtMost(16).Check(17)
			},
			want:    []string{"owner.Limited: 17 must not be above 16"},
			wantErr: fielderr.ErrAbove,
		},
		{
			name: "a limit within a kind carries the kind without naming it",
			args: func() error {
				return fielderr.Counts(fieldLimited).Between(1, 16).Within(errInvalidOwner).Check(17)
			},
			want:    []string{"owner.Limited: 17 must not be above 16"},
			wantErr: errInvalidOwner,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.args()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Check = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}
