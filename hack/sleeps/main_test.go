package main

import (
	"bytes"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	badCorpus  = "testdata/bad"
	goodCorpus = "testdata/good"
	badFile    = "a/a_test.go"
)

type args struct {
	allow     string
	arguments []string
}

type want struct {
	exit   int
	stdout string
}

func TestOnlyGrowthOverTheAllowLineFails(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a wait without an allow line fails",
			args: args{
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Unlisted(allowfile.Sleep, "a/a_test.go", 1) + "\n",
			},
		},
		{
			name: "a count equal to its line passes silently",
			args: args{
				allow:     badFile + " 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a count over its line fails",
			args: args{
				allow:     badFile + " 0 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Over(allowfile.Sleep, "a/a_test.go", 1, 1, 0) + "\n",
			},
		},
		{
			name: "a count below its line passes and asks to shrink the line",
			args: args{
				allow:     badFile + " 3 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   0,
				stdout: report.Warning(allowfile.Shrunk(allowfile.Sleep, "a/a_test.go", 1, 1)) + "\n",
			},
		},
		{
			name: "a line for a file without waits passes and names the stale line",
			args: args{
				allow:     badFile + " 1 — reason\nb/b_test.go 2 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   0,
				stdout: report.Warning(allowfile.Stale(allowfile.Sleep, "b/b_test.go", 2)) + "\n",
			},
		},
		{
			name: "a fake-clock corpus has no waits",
			args: args{
				arguments: []string{goodCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "the allow file name is printed",
			args: args{
				arguments: []string{"-allow-name"},
			},
			want: want{
				exit:   0,
				stdout: "sleep.allow\n",
			},
		},
		{
			name: "no root is a usage error",
			args: args{
				arguments: []string{},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "an allow line without a reason is a usage error",
			args: args{
				allow:     badFile + " 1\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "an unknown flag is a usage error",
			args: args{
				arguments: []string{"-bogus", badCorpus},
			},
			want: want{
				exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			got := want{
				exit: run(t.Context(), withAllow(t, tt.args), &stdout, &stderr),
			}
			got.stdout = stdout.String()
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
			}
		})
	}
}

func TestWaitsInsideASynctestBubbleCountOnlyOnRequest(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a bubble hides its waits",
			args: args{
				arguments: []string{goodCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "-bubbles counts them",
			args: args{
				arguments: []string{"-bubbles", goodCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Unlisted(allowfile.Sleep, "a/a_test.go", 1) + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			got := want{
				exit: run(t.Context(), tt.args.arguments, &stdout, &stderr),
			}
			got.stdout = stdout.String()
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
			}
		})
	}
}

func withAllow(t *testing.T, given args) []string {
	t.Helper()
	return tooltest.WithAllow(t, allowfile.Sleep, given.allow, given.arguments)
}
