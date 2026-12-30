package size_test

import (
	"errors"
	"math"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/size"
)

func TestParseReadsTheLargestMatchingUnit(t *testing.T) {
	type args struct {
		raw   string
		units []size.Unit
	}
	tests := []struct {
		name    string
		args    args
		want    int64
		wantErr error
	}{
		{
			name: "mebibytes",
			args: args{
				raw:   "64MiB",
				units: size.ConfigUnits(),
			},
			want: 67108864,
		},
		{
			name: "plain bytes",
			args: args{
				raw:   "512B",
				units: size.ConfigUnits(),
			},
			want: 512,
		},
		{
			name: "tebibytes only at runtime",
			args: args{
				raw:   "2TiB",
				units: size.RuntimeUnits(),
			},
			want: 2199023255552,
		},
		{
			name: "no unit suffix",
			args: args{
				raw:   "5",
				units: size.ConfigUnits(),
			},
			wantErr: size.ErrUnknownUnit,
		},
		{
			name: "a unit without a number",
			args: args{
				raw:   "MiB",
				units: size.ConfigUnits(),
			},
			wantErr: size.ErrNotDigits,
		},
		{
			name: "sign refused",
			args: args{
				raw:   "-1MiB",
				units: size.ConfigUnits(),
			},
			wantErr: size.ErrNotDigits,
		},
		{
			name: "product overflows",
			args: args{
				raw:   "9007199254740992KiB",
				units: size.ConfigUnits(),
			},
			wantErr: size.ErrOverflow,
		},
		{
			name: "number overflows",
			args: args{
				raw:   "9223372036854775808B",
				units: size.ConfigUnits(),
			},
			wantErr: size.ErrOverflow,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := size.Parse(tt.args.raw, tt.args.units)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseUnsignedAcceptsOnlyDecimalDigitsWithinInt64(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    int64
		wantErr error
	}{
		{
			name:    "empty",
			args:    "",
			wantErr: size.ErrNotDigits,
		},
		{
			name: "zero",
			args: "0",
		},
		{
			name:    "a sign",
			args:    "-1",
			wantErr: size.ErrNotDigits,
		},
		{
			name:    "a plus sign",
			args:    "+1",
			wantErr: size.ErrNotDigits,
		},
		{
			name:    "an underscore between digits",
			args:    "1_000",
			wantErr: size.ErrNotDigits,
		},
		{
			name:    "a space before the digits",
			args:    " 1",
			wantErr: size.ErrNotDigits,
		},
		{
			name:    "a digit that is not ASCII",
			args:    "٣",
			wantErr: size.ErrNotDigits,
		},
		{
			name:    "a trailing letter",
			args:    "1x",
			wantErr: size.ErrNotDigits,
		},
		{
			name: "the largest int64",
			args: "9223372036854775807",
			want: math.MaxInt64,
		},
		{
			name:    "one past the largest int64",
			args:    "9223372036854775808",
			wantErr: size.ErrOverflow,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := size.ParseUnsigned(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFormatNamesTheLargestWholeUnit(t *testing.T) {
	tests := []struct {
		name  string
		bytes int64
		want  string
	}{
		{
			name:  "gibibytes",
			bytes: 2147483648,
			want:  "2GiB",
		},
		{
			name:  "kibibytes",
			bytes: 3072,
			want:  "3KiB",
		},
		{
			name:  "uneven bytes",
			bytes: 1500,
			want:  "1500B",
		},
		{
			name:  "zero",
			bytes: 0,
			want:  "0B",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, size.Format(tt.bytes)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
