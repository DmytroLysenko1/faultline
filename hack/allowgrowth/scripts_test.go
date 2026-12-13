package main

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

const (
	requiredScript = "../required-tests.sh"
	guardLibrary   = "../guard-lib.sh"
	scriptTimeout  = time.Minute
)

func bash(t *testing.T, input string, arguments ...string) string {
	t.Helper()
	shell := runner.Command{
		Program: "bash",
		Input:   input,
		Timeout: scriptTimeout,
	}
	output, err := shell.Output(t.Context(), arguments...)
	if err != nil {
		t.Fatalf("bash %v: %v", arguments, err)
	}
	return string(output)
}

func TestTheJudgeReadsTheListTheRequiredTestsScriptChecks(t *testing.T) {
	if got := strings.TrimSpace(bash(t, "", requiredScript, "--list")); got != requiredPath {
		t.Errorf("%s --list = %q, the judge reads %q", requiredScript, got, requiredPath)
	}
}

func TestTheShellTestdataFilterKeepsWhatTheJudgeKeeps(t *testing.T) {
	names := []string{
		"hack/a/testdata",
		"hack/a/testdata/b.go",
		"testdata/c.go",
		"hack/a/testdatax.go",
		"hack/a/mytestdata/d.go",
		"hack/e.go",
	}
	kept := bash(t, strings.Join(names, "\n")+"\n", "-c", `source "$0" && drop_testdata`, guardLibrary)
	var want []string
	for _, name := range names {
		if !repopath.InTestdata(name) {
			want = append(want, name)
		}
	}
	if diff := cmp.Diff(want, strings.Fields(kept)); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}
