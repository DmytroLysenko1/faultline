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
)

var errUsage = errors.New("usage: mutateowner [-allow f] <package dir>")

type options struct {
	allow *allowfile.Flags
	dir   string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	if parsed.allow.Named {
		return report.Name(stdout, allowfile.MutateEquivalent)
	}
	allowed, err := allowfile.Read(allowfile.MutateEquivalent, parsed.allow.Path)
	if err != nil {
		return report.Usage(stderr, err)
	}
	found, err := judgePackage(context.Background(), parsed.dir)
	if err != nil {
		return report.Usage(stderr, err)
	}
	verdict := allowfile.Judge(allowfile.MutateEquivalent, found.survived, allowed)
	return report.FinishWarned(stdout, append(found.outside, verdict.Failing...), verdict.Warnings)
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
