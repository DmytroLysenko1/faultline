package main

import (
	"bytes"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	badCorpus     = "testdata/bad"
	goodCorpus    = "testdata/good"
	untypedCorpus = "testdata/untyped"
	badKey        = "a spawns-at a/a.go:7"
	movedKey      = "a spawns-at a/a.go:1"
)

func missingMsg() string {
	return allowfile.Unlisted(allowfile.LeakGuard, "a spawns-at a/a.go:7", 1) + "\n"
}

func staleMsg() string {
	return allowfile.Stale(allowfile.LeakGuard, "a spawns-at a/a.go:1", 1) + "\n"
}

type args struct {
	allow     string
	arguments []string
}

type want struct {
	exit   int
	stdout string
}

func TestASpawnWithoutAGoleakGuardFails(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a spawn in a package without TestMain goleak fails",
			args: args{
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: missingMsg(),
			},
		},
		{
			name: "a package with VerifyTestMain passes",
			args: args{
				arguments: []string{goodCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a goleak guard whose import does not resolve still counts",
			args: args{
				arguments: []string{untypedCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "an allow line by package passes silently",
			args: args{
				allow:     "a 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "an allow line by spawn site passes while the site does not move",
			args: args{
				allow:     badKey + " 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "an allow line for a moved spawn site is stale and the new site fails",
			args: args{
				allow:     movedKey + " 1 — reason\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit:   1,
				stdout: staleMsg() + missingMsg(),
			},
		},
		{
			name: "a line for a guarded package is stale and fails",
			args: args{
				allow:     "a 1 — reason\n",
				arguments: []string{goodCorpus},
			},
			want: want{
				exit:   1,
				stdout: allowfile.Stale(allowfile.LeakGuard, "a", 1) + "\n",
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
				stdout: "leakguard.allow\n",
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
				allow:     "a 1\n",
				arguments: []string{badCorpus},
			},
			want: want{
				exit: 2,
			},
		},
		{
			name: "a missing root is a usage error",
			args: args{
				arguments: []string{"testdata/missing"},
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
	return tooltest.WithAllow(t, allowfile.LeakGuard, given.allow, given.arguments)
}
