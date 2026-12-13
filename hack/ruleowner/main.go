package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

var errUsage = errors.New("usage: ruleowner [-allow f] <module dir> [patterns...]")

type options struct {
	allow    *allowfile.Flags
	sites    bool
	root     string
	patterns []string
}

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	if parsed.sites {
		return printSites(ctx, parsed, stdout, stderr)
	}
	return allowfile.Tool{
		Name:  allowfile.RuleOwner,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			work, err := record(ctx, parsed)
			if err != nil {
				return allowfile.Measurement{}, err
			}
			return allowfile.Measurement{
				Counts: work.findings(),
			}, nil
		},
	}.Run(stdout, stderr)
}

func printSites(ctx context.Context, parsed options, stdout, stderr io.Writer) int {
	return report.Run(stdout, stderr, func() (report.Verdict, error) {
		work, err := record(ctx, parsed)
		if err != nil {
			return report.Verdict{}, err
		}
		return report.Verdict{
			Failing: work.sites(),
		}, nil
	})
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("ruleowner", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<finding> <symbol> <owner> <count> — <reason>")
	sites := set.Bool("sites", false, "print every outside use behind each finding instead of checking the allow file")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("ruleowner flags: %w", err)
	}
	if !allow.Named && set.NArg() < 1 {
		return options{}, errUsage
	}
	patterns := []string{load.EveryPackage}
	if set.NArg() > 1 {
		patterns = set.Args()[1:]
	}
	return options{
		allow:    allow,
		sites:    *sites,
		root:     set.Arg(0),
		patterns: patterns,
	}, nil
}

func record(ctx context.Context, parsed options) (*recorder, error) {
	root, err := load.Absolute(parsed.root)
	if err != nil {
		return nil, fmt.Errorf("ruleowner root: %w", err)
	}
	module, err := load.Module(root)
	if err != nil {
		return nil, fmt.Errorf("ruleowner module: %w", err)
	}
	loaded, err := load.Load(ctx, load.Options{
		Root:     root,
		Patterns: parsed.patterns,
	})
	if err != nil {
		return nil, fmt.Errorf("ruleowner load: %w", err)
	}
	work := newRecorder(module)
	for index := range loaded {
		work.record(&loaded[index])
	}
	return work, nil
}
