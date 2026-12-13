package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

var errUsage = errors.New("usage: mutateowner [-allow f] <package dir>")

type options struct {
	allow *allowfile.Flags
	dir   string
}

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return allowfile.Tool{
		Name:  allowfile.MutateEquivalent,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			found, err := judgePackage(ctx, parsed.dir)
			return allowfile.Measurement{
				Counts:  found.survived,
				Failing: found.outside,
			}, err
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("mutateowner", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<file>:<line> <operator> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("mutateowner flags: %w", err)
	}
	if !allow.Named && set.NArg() != 1 {
		return options{}, errUsage
	}
	return options{
		allow: allow,
		dir:   set.Arg(0),
	}, nil
}
