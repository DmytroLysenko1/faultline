package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

const probesOf = "../load-%-probes.sh"

func TestTheScriptsOfTheLoadRun(t *testing.T) {
	for _, tool := range []string{"bash", "jq", "awk"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("the scripts need %s: %v", tool, err)
		}
	}
	readTheScripts(t)
	tests := []struct {
		name  string
		cases int
	}{
		{"verdict", 69},
		{"run", 63},
		{"scenario", 49},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			probeEveryGroup(t, strings.Replace(probesOf, "%", tc.name, 1), tc.cases)
		})
	}
}

func TestAProbeOfAnUnknownCaseFails(t *testing.T) {
	for _, script := range []string{"verdict", "run", "scenario"} {
		output, err := probed(t.Context(), strings.Replace(probesOf, "%", script, 1), "no such case")
		if err == nil || output != "no case is named 'no such case'" {
			t.Errorf("%s: err = %v, output %q, want a failure that names the case", script, err, output)
		}
	}
}

func TestEveryPartOfTheComparisonNamesABenchmarkOfTheTree(t *testing.T) {
	listed, err := exec.CommandContext(t.Context(), "bash", "-c", "source ../load-scenario.sh && parts").CombinedOutput()
	if err != nil {
		t.Fatalf("list the parts: %v\n%s", err, listed)
	}
	for part := range strings.Lines(string(listed)) {
		folder, pattern, _ := strings.Cut(strings.TrimSpace(part), " ")
		whole := strings.HasSuffix(pattern, "$")
		names := benchmarksIn(t, filepath.Join("..", "..", folder))
		for wanted := range strings.SplitSeq(pattern, "|") {
			wanted = strings.Trim(wanted, "^()$")
			if !slices.ContainsFunc(names, func(name string) bool {
				return name == wanted || !whole && strings.HasPrefix(name, wanted)
			}) {
				t.Errorf("%s has no benchmark %s, it has %v", folder, wanted, names)
			}
		}
	}
}

func benchmarksIn(t *testing.T, folder string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(folder, "*_test.go"))
	if err != nil {
		t.Fatalf("list the tests of %s: %v", folder, err)
	}
	var names []string
	for _, file := range files {
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read a test: %v", err)
		}
		for line := range strings.Lines(string(content)) {
			if name, found := strings.CutPrefix(line, "func Benchmark"); found {
				name, _, _ = strings.Cut(name, "(")
				names = append(names, "Benchmark"+name)
			}
		}
	}
	return names
}

func probeEveryGroup(t *testing.T, script string, cases int) {
	t.Helper()
	listed, err := probed(t.Context(), script, "--list")
	if err != nil {
		t.Fatalf("list the cases of %s: %v\n%s", script, err, listed)
	}
	groups := strings.Split(listed, "\n")
	var started, ran atomic.Int64
	t.Cleanup(func() {
		if started.Load() == int64(len(groups)) && ran.Load() != int64(cases) {
			t.Errorf("%s: %d cases ran, want %d", script, ran.Load(), cases)
		}
	})
	for _, group := range groups {
		t.Run(group, func(t *testing.T) {
			started.Add(1)
			t.Parallel()
			ran.Add(probeGroup(t, script, group))
		})
	}
}

func probeGroup(t *testing.T, script, group string) int64 {
	t.Helper()
	output, err := probed(t.Context(), script, group)
	if err != nil {
		t.Errorf("%s %q: %v", script, group, err)
	}
	lines := strings.Split(output, "\n")
	for _, line := range lines {
		name, _, _ := strings.Cut(line, " | ")
		t.Run(name, func(t *testing.T) {
			if !strings.HasSuffix(line, " | ok") {
				t.Error(line)
			}
		})
	}
	return int64(len(lines))
}

func probed(ctx context.Context, script, group string) (string, error) {
	output, err := exec.CommandContext(ctx, "bash", script, group).CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

func readTheScripts(t *testing.T) {
	t.Helper()
	scripts, err := filepath.Glob("../*.sh")
	if err != nil {
		t.Fatalf("list the scripts: %v", err)
	}
	for _, script := range scripts {
		if _, err := os.ReadFile(script); err != nil {
			t.Fatalf("a changed script makes the cached result old: %v", err)
		}
	}
}
