package main

import (
	"os/exec"
	"strings"
	"testing"
)

const probeCases = 44

func TestTheVerdict(t *testing.T) {
	output, err := exec.CommandContext(t.Context(), "bash", "../load-verdict-probes.sh").CombinedOutput()
	if err != nil {
		t.Errorf("probes: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) != probeCases {
		t.Errorf("%d cases ran, want %d:\n%s", len(lines), probeCases, output)
	}
	for _, line := range lines {
		name, _, _ := strings.Cut(line, " | ")
		t.Run(name, func(t *testing.T) {
			if !strings.HasSuffix(line, " | ok") {
				t.Error(line)
			}
		})
	}
}
