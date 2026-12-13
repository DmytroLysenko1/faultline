package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	badCorpus     = "testdata/bad"
	goodCorpus    = "testdata/good"
	formsCorpus   = "testdata/forms"
	allowFileName = "cmd-branches.allow"
	badLines      = "cmd/app/main.go identityOf 1 — reason\n" +
		"cmd/app/more.go checkUser 1 — reason\n" +
		"cmd/app/more.go supported 1 — reason\n" +
		"cmd/app/more.go timeoutOf 1 — reason\n" +
		"cmd/app/more.go verbose 1 — reason\n"
	formsLines = "cmd/app/forms.go both 1 — reason\n" +
		"cmd/app/forms.go bounds 2 — reason\n" +
		"cmd/app/forms.go commaOk 2 — reason\n" +
		"cmd/app/forms.go fallback 1 — reason\n" +
		"cmd/app/forms.go guarded 1 — reason\n" +
		"cmd/app/forms.go handler 1 — reason\n" +
		"cmd/app/forms.go holder.lookup 1 — reason\n" +
		"cmd/app/forms.go loops 2 — reason\n" +
		"cmd/app/forms.go negated 1 — reason\n" +
		"cmd/app/forms.go registry.pick 1 — reason\n" +
		"cmd/app/forms.go spawns 3 — reason\n" +
		"cmd/app/forms.go swallowed 1 — reason\n" +
		"cmd/app/forms.go waits 2 — reason\n"
)

type args struct {
	allow     string
	arguments []string
}

type want struct {
	exit   int
	stdout string
}

func TestEveryDecisionInCmdNeedsAnAllowLine(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "decisions in cmd without allow lines fail one line per unit",
			args: args{
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 1,
				stdout: allowfile.Unlisted(allowfile.CmdBranches, "cmd/app/main.go identityOf", 1) + "\n" +
					allowfile.Unlisted(allowfile.CmdBranches, "cmd/app/more.go checkUser", 1) + "\n" +
					allowfile.Unlisted(allowfile.CmdBranches, "cmd/app/more.go supported", 1) + "\n" +
					allowfile.Unlisted(allowfile.CmdBranches, "cmd/app/more.go timeoutOf", 1) + "\n" +
					allowfile.Unlisted(allowfile.CmdBranches, "cmd/app/more.go verbose", 1) + "\n",
			},
		},
		{
			name: "an error leaf and a wrapped parse error are not decisions",
			args: args{
				arguments: []string{goodCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "allow lines equal to the counts pass silently",
			args: args{
				allow:     badLines,
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a count over its line fails",
			args: args{
				allow:     strings.Replace(badLines, "identityOf 1", "identityOf 0", 1),
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Over(allowfile.CmdBranches, "cmd/app/main.go identityOf", 1, 1, 0) + "\n",
			},
		},
		{
			name: "a count below its line fails as well, the ratchet is an equality",
			args: args{
				allow:     strings.Replace(badLines, "identityOf 1", "identityOf 2", 1),
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Over(allowfile.CmdBranches, "cmd/app/main.go identityOf", 1, 1, 2) + "\n",
			},
		},
		{
			name: "a line for a unit without decisions is stale",
			args: args{
				allow:     "cmd/app/main.go identityOf 1 — reason\n",
				arguments: []string{goodCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Stale(allowfile.CmdBranches, "cmd/app/main.go identityOf", 1) + "\n",
			},
		},
		{
			name: "every decision form is counted once and an errors.Is branch is not counted",
			args: args{
				allow:     formsLines,
				arguments: []string{formsCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a line above its count is stale and fails",
			args: args{
				allow:     badLines + "cmd/app/main.go main 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Stale(allowfile.CmdBranches, "cmd/app/main.go main", 6) + "\n",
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

func TestUsageAndName(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "the allow file name is printed",
			args: args{
				arguments: []string{"-allow-name"},
			},
			want: want{
				exit:   0,
				stdout: "cmd-branches.allow\n",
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
			name: "an unknown flag is a usage error",
			args: args{
				arguments: []string{"-bogus", badCorpus},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "a root without cmd files is a usage error",
			args: args{
				arguments: []string{"testdata"},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "an allow line without a reason is a usage error",
			args: args{
				allow:     "cmd/app/main.go identityOf 1\n",
				arguments: []string{badCorpus},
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

func withAllow(t *testing.T, given args) []string {
	t.Helper()
	return tooltest.WithAllow(t, allowfile.CmdBranches, given.allow, given.arguments)
}
