package tooltest

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	allowFlag = "-allow"
	lineBreak = "\n"
)

type Tool func(arguments []string, stdout, stderr io.Writer) int

type Result struct {
	Exit   int
	Stdout string
	Stderr string
}

func InContext(tb testing.TB, main runner.Main) Tool {
	return func(arguments []string, stdout, stderr io.Writer) int {
		return main(tb.Context(), arguments, stdout, stderr)
	}
}

func Invoke(tool Tool, arguments []string) Result {
	var stdout, stderr bytes.Buffer
	exit := tool(arguments, &stdout, &stderr)
	return Result{
		Exit:   exit,
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}
}

func WithAllow(tb testing.TB, name, allow string, arguments []string) []string {
	tb.Helper()
	if allow == "" {
		return arguments
	}
	path := filetest.Write(tb, name, []byte(allow))
	return append([]string{allowFlag, path}, arguments...)
}

func Observed(stderr, expected string) string {
	if strings.Contains(stderr, expected) {
		return expected
	}
	return stderr
}

func Lines(text string) []string {
	if text == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(text, lineBreak), lineBreak)
}

type Args struct {
	Allow     string
	Arguments []string
}

type Want struct {
	Exit      int
	Stdout    string
	StderrHas string
}

type Case struct {
	Name string
	Args Args
	Want Want
}

func RunTable(t *testing.T, tool Tool, allowName string, tests []Case) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			result := Invoke(tool, WithAllow(t, allowName, tt.Args.Allow, tt.Args.Arguments))
			got := Want{
				Exit:      result.Exit,
				Stdout:    result.Stdout,
				StderrHas: Observed(result.Stderr, tt.Want.StderrHas),
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func Exited(tool Tool, arguments ...string) Want {
	result := Invoke(tool, arguments)
	return Want{
		Exit:   result.Exit,
		Stdout: result.Stdout,
	}
}
