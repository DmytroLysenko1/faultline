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
	harnessCorpus = "testdata/harness"
	allowFileName = "getters.allow"
	formsLines    = "forms.go Box.Count getter returns b.count 1 — reason\n" +
		"forms.go Box.Deep getter returns b.inner.value 1 — reason\n" +
		"forms.go Box.Items locked-reference returns b.items 1 — reason\n" +
		"forms.go Box.Pending getter returns b.count 1 — reason\n" +
		"forms.go Box.Pointer getter returns &b.count 1 — reason\n" +
		"uses.go Asserted.Total getter returns a.total 1 — reason\n" +
		"uses.go TestOnly.Total getter returns t.total 1 — reason\n"
)

type args struct {
	allow     string
	arguments []string
}

type want struct {
	exit   int
	stdout string
}

func TestAnExportedGetterNeedsAnAllowLine(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a getter on an exported type without an allow line fails",
			args: args{
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Unlisted(allowfile.Getters, "bad.go Journals.Opened getter returns u.journal", 1) + "\n",
			},
		},
		{
			name: "a getter used as an interface method, and conventional methods, are exempt",
			args: args{
				arguments: []string{goodCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "an allow line equal to the count passes silently",
			args: args{
				allow:     "bad.go Journals.Opened getter returns u.journal 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a line for a getter that is gone is stale and fails",
			args: args{
				allow:     "bad.go Journals.Opened getter returns u.journal 1 — reason\n",
				arguments: []string{goodCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Stale(allowfile.Getters, "bad.go Journals.Opened getter returns u.journal", 1) + "\n",
			},
		},
		{
			name: "a count over its line fails",
			args: args{
				allow:     "bad.go Journals.Opened getter returns u.journal 0 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Over(allowfile.Getters, "bad.go Journals.Opened getter returns u.journal", 1, 1, 0) + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRun(t, tt.args, tt.want)
		})
	}
}

func TestGetterShapesAndInterfaceUses(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "only plain getters and shared references count; snapshots, chans, params, tuples and hidden types do not",
			args: args{
				arguments: []string{formsCorpus},
			},
			want: want{
				exit: 1,
				stdout: allowfile.Unlisted(allowfile.Getters, "forms.go Box.Count getter returns b.count", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "forms.go Box.Deep getter returns b.inner.value", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "forms.go Box.Items locked-reference returns b.items", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "forms.go Box.Pending getter returns b.count", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "forms.go Box.Pointer getter returns &b.count", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "uses.go Asserted.Total getter returns a.total", 1) + "\n" +
					allowfile.Unlisted(allowfile.Getters, "uses.go TestOnly.Total getter returns t.total", 1) + "\n",
			},
		},
		{
			name: "every counted getter is allowed by one line and each interface use form exempts its type",
			args: args{
				allow:     formsLines,
				arguments: []string{formsCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a harness package also counts the uses from its tests",
			args: args{
				arguments: []string{harnessCorpus},
			},
			want: want{
				exit: 0,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRun(t, tt.args, tt.want)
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
				stdout: "getters.allow\n",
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
			name: "an allow line without a reason is a usage error",
			args: args{
				allow:     strings.TrimSuffix(formsLines, " — reason\n") + "\n",
				arguments: []string{formsCorpus},
			},
			want: want{
				exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRun(t, tt.args, tt.want)
		})
	}
}

func assertRun(t *testing.T, given args, expected want) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	got := want{
		exit: run(t.Context(), withAllow(t, given), &stdout, &stderr),
	}
	got.stdout = stdout.String()
	if diff := cmp.Diff(expected, got, cmp.AllowUnexported(want{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
	}
}

func withAllow(t *testing.T, given args) []string {
	t.Helper()
	return tooltest.WithAllow(t, allowfile.Getters, given.allow, given.arguments)
}
