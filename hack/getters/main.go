package main

import (
	"errors"
	"flag"
	"fmt"
	"go/types"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

type getterKind string

const (
	kindPlain  getterKind = "getter"
	kindLocked getterKind = "locked-snapshot"
	kindShared getterKind = "locked-reference"
)

const (
	testSuffix     = "_test.go"
	defaultPattern = "./..."
)

var errUsage = errors.New("usage: getters [-allow f] <root> [patterns...]")

type getter struct {
	file     string
	receiver string
	method   string
	path     string
	kind     getterKind
}

type interfaceUse struct {
	concrete types.Type
	port     *types.Interface
}

type options struct {
	allow    *allowfile.Flags
	root     string
	patterns []string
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
		Name:  allowfile.Getters,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			counts, err := check(parsed)
			return allowfile.Measurement{
				Counts: counts,
			}, err
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("getters", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<file> <receiver.method> <kind> <count> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("getters flags: %w", err)
	}
	if !allow.Named && set.NArg() < 1 {
		return options{}, errUsage
	}
	return options{
		allow:    allow,
		root:     set.Arg(0),
		patterns: patternsOf(set.Args()),
	}, nil
}

func patternsOf(positional []string) []string {
	if len(positional) > 1 {
		return positional[1:]
	}
	return []string{defaultPattern}
}

func check(parsed options) (map[string]int, error) {
	packages, err := load.Load(load.Options{
		Root:     parsed.root,
		Patterns: parsed.patterns,
		Tests:    true,
	})
	if err != nil {
		return nil, err
	}
	return measure(packages), nil
}

func measure(packages []load.Package) map[string]int {
	uses := usesBySource(packages)
	measured := map[string]int{}
	for index := range packages {
		countGetters(&packages[index], &uses, measured)
	}
	return measured
}

func countGetters(pkg *load.Package, uses *sourcedUses, measured map[string]int) {
	for _, found := range gettersIn(pkg, uses.of(pkg)) {
		if found.kind != kindLocked {
			measured[found.key()]++
		}
	}
}

func (g *getter) key() string {
	return g.file + " " + g.receiver + "." + g.method + " " + string(g.kind) + " returns " + g.path
}
