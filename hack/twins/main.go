package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	defaultMinNodes = 18
	minimumNodes    = 1
	lineNumberText  = `:[0-9]+`
)

var errUsage = errors.New("usage: twins [-min n>=1] [-allow f] <root>")

type options struct {
	allow    *allowfile.Flags
	minNodes int
	root     string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return allowfile.Tool{
		Name:  allowfile.Twins,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			counts, err := measure(parsed)
			return allowfile.Measurement{
				Counts: counts,
			}, err
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("twins", flag.ContinueOnError)
	set.SetOutput(stderr)
	minNodes := set.Int("min", defaultMinNodes, "smallest normalised body, in AST nodes, that is compared")
	allow := allowfile.Register(set, "<twin group without lines> <count> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("twins flags: %w", err)
	}
	if !allow.Named && (set.NArg() != 1 || *minNodes < minimumNodes) {
		return options{}, errUsage
	}
	return options{
		allow:    allow,
		minNodes: *minNodes,
		root:     set.Arg(0),
	}, nil
}

func measure(parsed options) (map[string]int, error) {
	root, err := load.Absolute(parsed.root)
	if err != nil {
		return nil, fmt.Errorf("twins root: %w", err)
	}
	found, err := scan(root, parsed.minNodes)
	if err != nil {
		return nil, err
	}
	lineNumber := regexp.MustCompile(lineNumberText)
	measured := map[string]int{}
	for _, line := range found {
		measured[lineNumber.ReplaceAllString(line, "")]++
	}
	return measured, nil
}
