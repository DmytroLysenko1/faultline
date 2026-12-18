package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

const (
	ruleLogged   = "error-logged-and-returned"
	ruleNotFound = "storage-error-as-notfound"
	ruleWrapVerb = "wrap-verb-breaks-errors-is"
)

var errUsage = errors.New("usage: errflow [-allow f] <root>")

type options struct {
	allow *allowfile.Flags
	root  string
}

type finding struct {
	rule     string
	file     string
	function string
}

func (f finding) key() string {
	return f.rule + " " + f.file + " " + f.function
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
		Name:  allowfile.ErrFlow,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			return measure(ctx, parsed.root)
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("errflow", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<rule> <file> <function> <count> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("errflow flags: %w", err)
	}
	if !allow.Named && set.NArg() != 1 {
		return options{}, errUsage
	}
	return options{
		allow: allow,
		root:  set.Arg(0),
	}, nil
}

func measure(ctx context.Context, root string) (allowfile.Measurement, error) {
	packages, err := load.Load(ctx, load.Options{
		Root:     root,
		Patterns: []string{load.EveryPackage},
	})
	if err != nil {
		return allowfile.Measurement{}, err
	}
	counts := map[string]int{}
	for _, found := range analyze(packages) {
		counts[found.key()]++
	}
	return allowfile.Measurement{
		Counts: counts,
	}, nil
}

func analyze(packages []load.Package) []finding {
	index := buildIndex(packages)
	var found []finding
	for _, current := range index.units {
		found = slices.Concat(found, current.loggedAndReturned(), current.notFound(), index.lossyWraps(current))
	}
	return found
}
