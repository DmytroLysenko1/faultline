package report

import (
	"bytes"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
)

var errBroken = errors.New("broken pipe")

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) {
	return 0, errBroken
}

type want struct {
	exit   int
	stdout string
}

func TestFinish(t *testing.T) {
	type args struct {
		failing  []string
		warnings []string
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "nothing to say is clean and silent",
			want: want{
				exit: ExitClean,
			},
		},
		{
			name: "failing lines are sorted, deduplicated and exit 1",
			args: args{
				failing: []string{"b", "a", "b", "a"},
			},
			want: want{
				exit:   ExitHits,
				stdout: "a\nb\n",
			},
		},
		{
			name: "warnings alone are prefixed and exit 0",
			args: args{
				warnings: []string{"w2", "w1", "w2"},
			},
			want: want{
				exit:   ExitClean,
				stdout: "warning: w1\nwarning: w2\n",
			},
		},
		{
			name: "failing precede warnings regardless of sort order",
			args: args{
				failing:  []string{"z"},
				warnings: []string{"a"},
			},
			want: want{
				exit:   ExitHits,
				stdout: "z\nwarning: a\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout bytes.Buffer
			exit := finish(&stdout, tt.args.failing, tt.args.warnings)
			got := want{
				exit:   exit,
				stdout: stdout.String(),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFinishDoesNotReorderTheCallersSlice(t *testing.T) {
	lines := []string{"b", "a"}
	var stdout bytes.Buffer
	finish(&stdout, lines, nil)
	if diff := cmp.Diff([]string{"b", "a"}, lines); diff != "" {
		t.Errorf("input mutated (-want +got):\n%s", diff)
	}
}

func TestFinishOnABrokenStdoutIsAUsageExit(t *testing.T) {
	tests := []struct {
		name string
		run  func() int
		want int
	}{
		{
			name: "failing lines",
			run: func() int {
				return finish(brokenWriter{}, []string{"a"}, nil)
			},
			want: ExitUsage,
		},
		{
			name: "warnings only",
			run: func() int {
				return finish(brokenWriter{}, nil, []string{"w"})
			},
			want: ExitUsage,
		},
		{
			name: "nothing to write",
			run: func() int {
				return finish(brokenWriter{}, nil, nil)
			},
			want: ExitClean,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.run(); got != tt.want {
				t.Errorf("exit = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestUsagePrintsTheErrorToStderr(t *testing.T) {
	var stderr bytes.Buffer
	exit := Usage(&stderr, errBroken)
	got := want{
		exit:   exit,
		stdout: stderr.String(),
	}
	if diff := cmp.Diff(want{
		exit:   ExitUsage,
		stdout: "broken pipe\n",
	}, got, cmp.AllowUnexported(want{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestName(t *testing.T) {
	var stdout bytes.Buffer
	exit := Name(&stdout, "sleep.allow")
	got := want{
		exit:   exit,
		stdout: stdout.String(),
	}
	if diff := cmp.Diff(want{
		exit:   ExitClean,
		stdout: "sleep.allow\n",
	}, got, cmp.AllowUnexported(want{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
	if exit := Name(brokenWriter{}, "x"); exit != ExitUsage {
		t.Errorf("broken stdout exit = %d, want %d", exit, ExitUsage)
	}
}

func TestExitCodesAreTheDocumentedOnes(t *testing.T) {
	if diff := cmp.Diff([]int{0, 1, 2}, []int{ExitClean, ExitHits, ExitUsage}); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestRunReportsTheVerdictOrTheError(t *testing.T) {
	type args struct {
		verdict Verdict
		err     error
	}
	type outcome struct {
		exit   int
		stdout string
		stderr string
	}
	tests := []struct {
		name string
		args args
		want outcome
	}{
		{
			name: "a clean verdict exits 0 silently",
			want: outcome{
				exit: ExitClean,
			},
		},
		{
			name: "failing lines and warnings are printed and exit 1",
			args: args{
				verdict: Verdict{
					Failing:  []string{"b", "a"},
					Warnings: []string{"w"},
				},
			},
			want: outcome{
				exit:   ExitHits,
				stdout: "a\nb\nwarning: w\n",
			},
		},
		{
			name: "warnings alone exit 0",
			args: args{
				verdict: Verdict{
					Warnings: []string{"w"},
				},
			},
			want: outcome{
				exit:   ExitClean,
				stdout: "warning: w\n",
			},
		},
		{
			name: "an error is a usage exit on stderr and drops the verdict",
			args: args{
				verdict: Verdict{
					Failing: []string{"a"},
				},
				err: errBroken,
			},
			want: outcome{
				exit:   ExitUsage,
				stderr: "broken pipe\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			exit := Run(&stdout, &stderr, func() (Verdict, error) {
				return tt.args.verdict, tt.args.err
			})
			got := outcome{
				exit:   exit,
				stdout: stdout.String(),
				stderr: stderr.String(),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(outcome{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
