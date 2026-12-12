package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	unitDir      = "testdata/unit"
	benchDir     = "testdata/unit/bench"
	fixturePkg   = "p"
	benchmark    = "BenchmarkName"
	smallCount   = 10
	largeCount   = 110
	profileMode  = "mode: count\n"
	profileLine  = "example.com/fixture/p/p.go:%d.1,%d.2 1 %d\n"
	benchRefused = "deltacover p/%s:%d uses testing.B.%s; a measured benchmark may only use for b.Loop()"
)

type block struct {
	first int
	last  int
}

type args struct {
	base     string
	head     string
	tree     string
	bench    string
	name     string
	large    map[string]int
	excluded string
}

type want struct {
	exit   int
	stdout []string
}

func headBlocks() map[string]block {
	return map[string]block{
		"names": {
			first: 3,
			last:  5,
		},
		"Name": {
			first: 7,
			last:  9,
		},
		"Kept": {
			first: 11,
			last:  13,
		},
		"Dropped": {
			first: 15,
			last:  17,
		},
	}
}

func baseBlocks() map[string]block {
	return map[string]block{
		"Name": {
			first: 5,
			last:  7,
		},
		"Kept": {
			first: 9,
			last:  11,
		},
		"Dropped": {
			first: 13,
			last:  15,
		},
	}
}

func treeBlocks(tree string) map[string]block {
	if tree != "base" {
		return headBlocks()
	}
	return baseBlocks()
}

func refused(file string, line int, name string) string {
	return fmt.Sprintf(benchRefused, file, line, name)
}

func TestEveryTargetMustRunPerIterationAndTheBenchOnlyLoops(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "every target block gains a hundred counts per hundred iterations",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "loop",
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a base user of the rewritten var that runs once per benchmark fails",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "loop",
				large: map[string]int{
					"Name": 50,
				},
			},
			want: want{
				exit:   1,
				stdout: []string{fmt.Sprintf(notPerIteration, perIterationDelta, "Name", 40)},
			},
		},
		{
			name: "a function the head adds is a target of its own",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "loop",
				large: map[string]int{
					"names": 70,
				},
			},
			want: want{
				exit:   1,
				stdout: []string{fmt.Sprintf(notPerIteration, perIterationDelta, "names", 60)},
			},
		},
		{
			name: "a function neither side changed is no target",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "loop",
				large: map[string]int{
					"Kept": smallCount,
				},
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a target with no block in the profile fails",
			args: args{
				base:     "base",
				head:     "head",
				tree:     "head",
				bench:    "loop",
				excluded: "Dropped",
			},
			want: want{
				exit:   1,
				stdout: []string{"deltacover target has no covered block: Dropped"},
			},
		},
		{
			name: "a base target the head removes is gone in the head tree",
			args: args{
				base:  "base",
				head:  "gone",
				tree:  "gone",
				bench: "loop",
			},
			want: want{
				exit:   1,
				stdout: []string{"deltacover target gone in the measured tree: Dropped"},
			},
		},
		{
			name: "a function only the head adds is skipped in the base tree",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "base",
				bench: "loop",
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a change that rewrites nothing derives no target",
			args: args{
				base:  "base",
				head:  "same",
				tree:  "same",
				bench: "loop",
			},
			want: want{
				exit:   1,
				stdout: []string{noTarget + fixturePkg},
			},
		},
		{
			name: "b.N and b.ResetTimer in the bench file each fail on their line",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "byN",
			},
			want: want{
				exit: 1,
				stdout: []string{
					refused("p_bench_test.go", 10, "ResetTimer"),
					refused("p_bench_test.go", 11, "N"),
				},
			},
		},
		{
			name: "timer controls in a helper the benchmark reaches fail in the helper file",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "helper",
			},
			want: want{
				exit: 1,
				stdout: []string{
					refused("helper_test.go", 10, "StopTimer"),
					refused("helper_test.go", 12, "StartTimer"),
				},
			},
		},
		{
			name: "b.N through an embedded testing.B resolves to testing.B",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "embedded",
			},
			want: want{
				exit:   1,
				stdout: []string{refused("p_bench_test.go", 15, "N")},
			},
		},
		{
			name: "b.N in a benchmark the measured one never reaches passes",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "unreached",
			},
			want: want{
				exit: 0,
			},
		},
		{
			name: "a benchmark the measured package does not declare fails",
			args: args{
				base:  "base",
				head:  "head",
				tree:  "head",
				bench: "loop",
				name:  "BenchmarkMissing",
			},
			want: want{
				exit:   1,
				stdout: []string{benchGone + "BenchmarkMissing"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			exit := run(t.Context(), measuredArguments(t, tt.args), &stdout, &stderr)
			got := want{
				exit:   exit,
				stdout: tooltest.Lines(stdout.String()),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
			}
		})
	}
}

func TestBadInvocationsExitTwo(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.cov")
	tests := []struct {
		name      string
		arguments func(t *testing.T) []string
		want      string
	}{
		{
			name: "a missing flag",
			arguments: func(t *testing.T) []string {
				return measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})[2:]
			},
			want: errUsage.Error(),
		},
		{
			name: "a positional argument",
			arguments: func(t *testing.T) []string {
				return append(measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				}), "extra")
			},
			want: errUsage.Error(),
		},
		{
			name: "an unknown flag",
			arguments: func(_ *testing.T) []string {
				return []string{"-unknown"}
			},
			want: "deltacover flags: flag provided but not defined: -unknown",
		},
		{
			name: "a base tree without the package",
			arguments: func(t *testing.T) []string {
				arguments := measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})
				arguments[1] = t.TempDir()
				return arguments
			},
			want: "",
		},
		{
			name: "a head tree without the package",
			arguments: func(t *testing.T) []string {
				arguments := measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})
				arguments[3] = t.TempDir()
				return arguments
			},
			want: "",
		},
		{
			name: "a measured tree without the package",
			arguments: func(t *testing.T) []string {
				arguments := measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})
				arguments[7] = t.TempDir()
				return arguments
			},
			want: "",
		},
		{
			name: "an unreadable small profile",
			arguments: func(t *testing.T) []string {
				arguments := measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})
				arguments[11] = missing
				return arguments
			},
			want: "coverprofile " + missing,
		},
		{
			name: "an unreadable large profile",
			arguments: func(t *testing.T) []string {
				arguments := measuredArguments(t, args{
					base:  "base",
					head:  "head",
					tree:  "head",
					bench: "loop",
				})
				arguments[13] = missing
				return arguments
			},
			want: "coverprofile " + missing,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			exit := run(t.Context(), tt.arguments(t), &stdout, &stderr)
			got := []any{exit, stdout.String(), strings.Contains(stderr.String(), tt.want)}
			if diff := cmp.Diff([]any{2, "", true}, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s\nstderr: %s", diff, stderr.String())
			}
		})
	}
}

func measuredArguments(t *testing.T, given args) []string {
	t.Helper()
	tree := t.TempDir()
	filetest.CopyAt(t, filepath.Join(unitDir, given.tree), tree)
	filetest.CopyAt(t, filepath.Join(benchDir, given.bench), filepath.Join(tree, fixturePkg))
	small := profile(t, given.tree, nil, given.excluded, smallCount)
	large := profile(t, given.tree, given.large, given.excluded, largeCount)
	name := given.name
	if name == "" {
		name = benchmark
	}
	return []string{
		"-base", filepath.Join(unitDir, given.base),
		"-head", filepath.Join(unitDir, given.head),
		"-pkg", fixturePkg,
		"-tree", tree,
		"-bench", name,
		"-small", small,
		"-large", large,
	}
}

func profile(t *testing.T, tree string, overrides map[string]int, excluded string, count int) string {
	t.Helper()
	var text strings.Builder
	text.WriteString(profileMode)
	for name, span := range treeBlocks(tree) {
		if name == excluded {
			continue
		}
		fmt.Fprintf(&text, profileLine, span.first, span.last, countOf(overrides, name, count))
	}
	path := filepath.Join(t.TempDir(), fmt.Sprintf("%d.cov", count))
	if err := os.WriteFile(path, []byte(text.String()), 0o600); err != nil {
		t.Fatalf("profile: %v", err)
	}
	return path
}

func countOf(overrides map[string]int, name string, count int) int {
	if override, found := overrides[name]; found {
		return override
	}
	return count
}
