package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	requiredScript = "../required-tests.sh"
	guardLibrary   = "../guard-lib.sh"
	rerunScript    = "../rerun-flaky.sh"
	scriptTimeout  = time.Minute
	failedRun      = "42"
	rerunCall      = "run rerun 42 --failed --repo owner/repository\n"
	fakeGitHub     = `#!/usr/bin/env bash
case "$*" in
api*/actions/runs/42/jobs*) printf '%s\n' 7 ;;
api*/actions/jobs/7/logs*) printf '%s\n' "$FAKE_JOB_LOG" ;;
*) printf '%s\n' "$*" >>"$FAKE_CALLS" ;;
esac
`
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

func TestOnlyAJobThatLostTheNetworkIsRerun(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "a download that did not reach the server",
			args: "curl: (7) Failed to connect to github.com port 443 after 1 ms: Couldn't connect to server",
			want: rerunCall,
		},
		{
			name: "an artifact upload that timed out",
			args: "2026-12-21T23:09:23.6133441Z ##[error]Failed to CreateArtifact: Unable to make request: ETIMEDOUT",
			want: rerunCall,
		},
		{
			name: "an artifact name that is taken",
			args: "##[error]Failed to CreateArtifact: Received non-retryable error: " +
				"Failed request: (409) Conflict: an artifact with this name already exists on the workflow run",
			want: "",
		},
		{
			name: "a timeout outside the artifact upload",
			args: "dial_test.go:12: connect: ETIMEDOUT",
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := filetest.Write(t, "calls", nil)
			github := filetest.Executable(t, "gh", []byte(fakeGitHub))
			t.Setenv("PATH", filepath.Dir(github)+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("GH_REPO", "owner/repository")
			t.Setenv("FAKE_JOB_LOG", tt.args)
			t.Setenv("FAKE_CALLS", calls)
			bash(t, "", rerunScript, failedRun)
			got, err := os.ReadFile(calls)
			if err != nil {
				t.Fatalf("read %s: %v", calls, err)
			}
			if diff := cmp.Diff(tt.want, string(got)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
