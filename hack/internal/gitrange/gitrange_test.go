package gitrange

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

var errCheck = errors.New("check failed")

func TestRunParsesTheRangeAndReportsTheCheck(t *testing.T) {
	type args struct {
		arguments []string
		lines     []string
		err       error
	}
	type want struct {
		exit   int
		span   Range
		marked bool
		stdout string
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "repo and base with the default head pass to the check",
			args: args{
				arguments: []string{"-repo", "r", "-base", "b"},
			},
			want: want{
				exit: report.ExitClean,
				span: Range{
					Repo: "r",
					Base: "b",
					Head: "HEAD",
				},
			},
		},
		{
			name: "an explicit head and the tool flag reach the check, lines fail",
			args: args{
				arguments: []string{"-mark", "-repo", "r", "-base", "b", "-head", "h"},
				lines:     []string{"drift"},
			},
			want: want{
				exit: report.ExitHits,
				span: Range{
					Repo: "r",
					Base: "b",
					Head: "h",
				},
				marked: true,
				stdout: "drift\n",
			},
		},
		{
			name: "a check error is a usage exit",
			args: args{
				arguments: []string{"-repo", "r", "-base", "b"},
				err:       errCheck,
			},
			want: want{
				exit: report.ExitUsage,
				span: Range{
					Repo: "r",
					Base: "b",
					Head: "HEAD",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := want{}
			tool := Tool{
				Name: "probe",
				Flags: func(set *flag.FlagSet) {
					set.BoolVar(&got.marked, "mark", false, "probe flag")
				},
				Check: func(_ context.Context, span Range) ([]string, error) {
					got.span = span
					return tt.args.lines, tt.args.err
				},
			}
			var stdout, stderr bytes.Buffer
			got.exit = tool.Run(t.Context(), tt.args.arguments, &stdout, &stderr)
			got.stdout = stdout.String()
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnIncompleteRangeIsAUsageErrorWithoutACheck(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "no repo",
			args: []string{"-base", "b"},
		},
		{
			name: "no base",
			args: []string{"-repo", "r"},
		},
		{
			name: "a stray argument",
			args: []string{"-repo", "r", "-base", "b", "extra"},
		},
		{
			name: "an unknown flag",
			args: []string{"-repo", "r", "-base", "b", "-nope"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checked := false
			tool := Tool{
				Name: "probe",
				Check: func(context.Context, Range) ([]string, error) {
					checked = true
					return nil, nil
				},
			}
			var stdout, stderr bytes.Buffer
			exit := tool.Run(t.Context(), tt.args, &stdout, &stderr)
			if exit != report.ExitUsage || checked {
				t.Errorf("exit = %d, checked = %v, want %d without a check", exit, checked, report.ExitUsage)
			}
		})
	}
}
