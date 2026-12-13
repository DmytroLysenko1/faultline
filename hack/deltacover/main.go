package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

const (
	toolName    = "deltacover"
	localPrefix = "./"
	noTarget    = "deltacover no target derived: the change rewrites no package var and no function in "
)

var (
	errUsage = errors.New("usage: deltacover -base <tree> -head <tree> -pkg <dir> -tree <tree> -bench <name> " +
		"-small <cover> -large <cover>")
	errLoad = errors.New("deltacover cannot load exactly one package")
)

type options struct {
	base      string
	head      string
	dir       string
	tree      string
	benchmark string
	small     string
	large     string
}

type measurement struct {
	packages []load.Package
	root     string
	small    map[blockKey]int
	large    map[blockKey]int
}

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	return report.Run(stdout, stderr, func() (report.Verdict, error) {
		parsed, err := parse(arguments, stderr)
		if err != nil {
			return report.Verdict{}, err
		}
		lines, err := findings(ctx, &parsed)
		return report.Verdict{
			Failing: lines,
		}, err
	})
}

func findings(ctx context.Context, parsed *options) ([]string, error) {
	targets, err := deriveTargets(ctx, parsed)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return []string{noTarget + parsed.dir}, nil
	}
	measured, err := measure(ctx, parsed)
	if err != nil {
		return nil, err
	}
	return slices.Concat(benchFindings(measured, parsed.benchmark), check(measured, targets)), nil
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet(toolName, flag.ContinueOnError)
	set.SetOutput(stderr)
	parsed := options{}
	set.StringVar(&parsed.base, "base", "", "tree before the change")
	set.StringVar(&parsed.head, "head", "", "tree after the change")
	set.StringVar(&parsed.dir, "pkg", "", "package directory relative to the trees")
	set.StringVar(&parsed.tree, "tree", "", "tree the profiles were taken in")
	set.StringVar(&parsed.benchmark, "bench", "", "benchmark function the profiles ran")
	set.StringVar(&parsed.small, "small", "", "coverprofile at the smaller -benchtime")
	set.StringVar(&parsed.large, "large", "", "coverprofile at the larger -benchtime")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("%s flags: %w", toolName, err)
	}
	if slices.Contains(parsed.required(), "") || set.NArg() != 0 {
		return options{}, errUsage
	}
	return parsed, nil
}

func (o *options) required() []string {
	return []string{o.base, o.head, o.dir, o.tree, o.benchmark, o.small, o.large}
}

func deriveTargets(ctx context.Context, parsed *options) ([]target, error) {
	base, err := loadOne(ctx, parsed.base, parsed.dir)
	if err != nil {
		return nil, err
	}
	head, err := loadOne(ctx, parsed.head, parsed.dir)
	if err != nil {
		return nil, err
	}
	return derive(&base, &head)
}

func loadOne(ctx context.Context, tree, dir string) (load.Package, error) {
	loaded, err := load.Load(ctx, load.Options{
		Root:     tree,
		Patterns: []string{localPrefix + dir},
	})
	if err != nil {
		return load.Package{}, fmt.Errorf("%s %s: %w", tree, dir, err)
	}
	if len(loaded) != 1 {
		return load.Package{}, fmt.Errorf("%s %s: %w", tree, dir, errLoad)
	}
	return loaded[0], nil
}

func measure(ctx context.Context, parsed *options) (measurement, error) {
	root, err := load.Absolute(parsed.tree)
	if err != nil {
		return measurement{}, fmt.Errorf("%s: %w", parsed.tree, err)
	}
	packages, err := load.Load(ctx, load.Options{
		Root:     root,
		Patterns: []string{localPrefix + parsed.dir},
		Tests:    true,
	})
	if err != nil {
		return measurement{}, fmt.Errorf("%s %s: %w", parsed.tree, parsed.dir, err)
	}
	if len(packages) == 0 {
		return measurement{}, fmt.Errorf("%s %s: %w", parsed.tree, parsed.dir, errLoad)
	}
	small, err := counts(parsed.small)
	if err != nil {
		return measurement{}, err
	}
	large, err := counts(parsed.large)
	return measurement{
		packages: packages,
		root:     root,
		small:    small,
		large:    large,
	}, err
}
