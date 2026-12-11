package main

import (
	"os/exec"
	"strings"
	"testing"
)

const requiredScript = "../required-tests.sh"

func TestTheJudgeReadsTheListTheRequiredTestsScriptChecks(t *testing.T) {
	output, err := exec.CommandContext(t.Context(), "bash", requiredScript, "--list").Output()
	if err != nil {
		t.Fatalf("bash %s --list: %v", requiredScript, err)
	}
	if got := strings.TrimSpace(string(output)); got != requiredPath {
		t.Errorf("%s --list = %q, the judge reads %q", requiredScript, got, requiredPath)
	}
}
