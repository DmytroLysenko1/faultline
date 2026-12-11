package report

import (
	"errors"
	"fmt"
	"io"
	"slices"
)

const (
	ExitClean = 0
	ExitHits  = 1
	ExitUsage = 2
)

const warningPrefix = "warning: "

type Verdict struct {
	Failing  []string
	Warnings []string
}

func Run(stdout, stderr io.Writer, check func() (Verdict, error)) int {
	verdict, err := check()
	if err != nil {
		return Usage(stderr, err)
	}
	return finish(stdout, verdict.Failing, verdict.Warnings)
}

func Usage(stderr io.Writer, err error) int {
	_, _ = fmt.Fprintln(stderr, err)
	return ExitUsage
}

func Name(stdout io.Writer, name string) int {
	if _, err := fmt.Fprintln(stdout, name); err != nil {
		return ExitUsage
	}
	return ExitClean
}

func finish(stdout io.Writer, failing, warnings []string) int {
	prefixed := make([]string, 0, len(warnings))
	for _, warning := range warnings {
		prefixed = append(prefixed, Warning(warning))
	}
	if err := write(stdout, append(sorted(failing), sorted(prefixed)...)); err != nil {
		return ExitUsage
	}
	if len(failing) > 0 {
		return ExitHits
	}
	return ExitClean
}

func Warning(line string) string {
	return warningPrefix + line
}

func sorted(lines []string) []string {
	ordered := slices.Clone(lines)
	slices.Sort(ordered)
	return slices.Compact(ordered)
}

func write(stdout io.Writer, lines []string) error {
	errs := make([]error, 0, len(lines))
	for _, line := range lines {
		_, err := fmt.Fprintln(stdout, line)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
