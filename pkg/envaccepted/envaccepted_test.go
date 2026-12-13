package envaccepted_test

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
)

func TestOnlySortedUniqueUpperCaseNamesOnePerLineParse(t *testing.T) {
	type args struct {
		content string
	}
	tests := []struct {
		name    string
		args    args
		want    []string
		wantErr error
	}{
		{
			name: "an empty file accepts nothing",
			args: args{
				content: "",
			},
		},
		{
			name: "sorted unique names parse",
			args: args{
				content: "GOMEMLIMIT\nNATS_URL\nX9_\n",
			},
			want: []string{"GOMEMLIMIT", "NATS_URL", "X9_"},
		},
		{
			name: "a file without a final line break parses",
			args: args{
				content: "A\nB",
			},
			want: []string{"A", "B"},
		},
		{
			name: "two names on one line are refused",
			args: args{
				content: "A B\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a lower-case name is refused",
			args: args{
				content: "nats_url\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a leading digit is refused",
			args: args{
				content: "9A\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a leading underscore is refused",
			args: args{
				content: "_A\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a blank line is refused",
			args: args{
				content: "A\n\nB\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a comment is refused",
			args: args{
				content: "# A\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a trailing space is refused",
			args: args{
				content: "A \n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a hyphen is refused",
			args: args{
				content: "A-B\n",
			},
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "unsorted names are refused",
			args: args{
				content: "B\nA\n",
			},
			wantErr: envaccepted.ErrOrder,
		},
		{
			name: "a repeated name is refused",
			args: args{
				content: "A\nA\n",
			},
			wantErr: envaccepted.ErrOrder,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envaccepted.Parse(tt.args.content)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestANameIsOneUpperCaseEnvName(t *testing.T) {
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "upper case letters, digits and underscores after the first letter pass",
			args: "NATS_URL9",
			want: true,
		},
		{
			name: "one letter passes",
			args: "A",
			want: true,
		},
		{
			name: "an empty name fails",
			args: "",
		},
		{
			name: "a lower-case letter fails",
			args: "NATs",
		},
		{
			name: "a leading digit fails",
			args: "9A",
		},
		{
			name: "a leading underscore fails",
			args: "_A",
		},
		{
			name: "a space fails",
			args: "A B",
		},
		{
			name: "a line break fails",
			args: "A\n",
		},
		{
			name: "a byte above the upper-case range fails",
			args: "A[",
		},
		{
			name: "a byte above the digit range fails",
			args: "A:",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := envaccepted.Name(tt.args); got != tt.want {
				t.Errorf("Name(%q) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}
