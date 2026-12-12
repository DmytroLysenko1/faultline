package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	toolName        = "placement"
	defaultGolangci = ".golangci.yml"
	locationMark    = " at "
	kindSeparator   = " "
)

var (
	errUsage = errors.New("usage: placement [-gen] [-binaries] [-checklist f] [-owners f] [-map f] " +
		"[-golangci f] [-allow f] <root>")
)

type options struct {
	allow         *allowfile.Flags
	checklistPath string
	ownersPath    string
	golangciPath  string
	mapPath       string
	mapName       string
	generate      bool
	printMap      bool
	binaries      bool
	root          string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type mode func(parsed *options, stdout, stderr io.Writer) int

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return parsed.mode()(&parsed, stdout, stderr)
}

type choice struct {
	selected bool
	run      mode
}

func (o *options) choices() []choice {
	return []choice{
		{
			selected: o.printMap,
			run:      printMapMode,
		},
		{
			selected: o.ownersPath != "",
			run:      inBackground(ownersMode),
		},
		{
			selected: o.binaries,
			run:      inBackground(binariesMode),
		},
		{
			selected: o.checklistPath != "",
			run:      inBackground(checklistMode),
		},
		{
			selected: o.generate,
			run:      generateMode,
		},
	}
}

func (o *options) mode() mode {
	choices := o.choices()
	index := slices.IndexFunc(choices, func(each choice) bool {
		return each.selected
	})
	if index < 0 {
		return treeMode
	}
	return choices[index].run
}

func inBackground(run func(ctx context.Context, parsed *options, stdout, stderr io.Writer) int) mode {
	return func(parsed *options, stdout, stderr io.Writer) int {
		return run(context.Background(), parsed, stdout, stderr)
	}
}

func printMapMode(_ *options, stdout, stderr io.Writer) int {
	return printMapName(stdout, stderr)
}

func treeMode(parsed *options, stdout, stderr io.Writer) int {
	return allowfile.Tool{
		Name:  allowfile.Placement,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			counts, err := treeMeasure(parsed)
			return allowfile.Measurement{
				Counts: counts,
			}, err
		},
		Advisory: warningKey,
	}.Run(stdout, stderr)
}

func printMapName(stdout, stderr io.Writer) int {
	if _, err := fmt.Fprintln(stdout, placementmap.Path); err != nil {
		return report.Usage(stderr, err)
	}
	return 0
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet(toolName, flag.ContinueOnError)
	set.SetOutput(stderr)
	var parsed options
	parsed.register(set)
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("placement flags: %w", err)
	}
	return parsed.resolved(set)
}

func (o *options) register(set *flag.FlagSet) {
	set.BoolVar(&o.generate, "gen", false, "print a map for the tree instead of checking it")
	set.StringVar(&o.mapName, "map", placementmap.Path, "map file, relative to root")
	set.StringVar(&o.golangciPath, "golangci", defaultGolangci, "golangci config, relative to root")
	o.allow = allowfile.Register(set, "<finding key> <count> — <reason>")
	set.StringVar(&o.checklistPath, "checklist", "", "checklist.out: check only the reviewer answers against the map")
	set.StringVar(&o.ownersPath, "owners", "", "file of changed Go paths: print the owner packages they touch")
	set.BoolVar(&o.printMap, "map-name", false, "print the default map path and exit")
	set.BoolVar(&o.binaries, "binaries", false, "print the binary dirs under cmd/, one per line")
}

func (o *options) resolved(set *flag.FlagSet) (options, error) {
	if o.allow.Named {
		return options{
			allow: o.allow,
		}, nil
	}
	if o.printMap {
		return options{
			printMap: true,
		}, nil
	}
	if set.NArg() != 1 {
		return options{}, errUsage
	}
	root, err := load.Absolute(set.Arg(0))
	o.root = root
	o.golangciPath = resolve(root, o.golangciPath)
	o.mapPath = resolve(root, o.mapName)
	return *o, err
}

func generateMode(parsed *options, stdout, stderr io.Writer) int {
	scanned, err := scan(parsed.root)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return printMap(stdout, stderr, generated(scanned.packages))
}

func treeMeasure(parsed *options) (map[string]int, error) {
	scanned, err := scan(parsed.root)
	if err != nil {
		return nil, err
	}
	lines, err := findings(parsed, scanned)
	if err != nil {
		return nil, err
	}
	return keyed(lines), nil
}

func findings(parsed *options, scanned *tree) ([]string, error) {
	mapped, err := placementmap.Read(parsed.mapPath)
	if err != nil {
		return nil, err
	}
	guards, err := depguardHarness(parsed.golangciPath)
	if err != nil {
		return nil, err
	}
	unlisted, err := envRowFindings(parsed.root)
	if err != nil {
		return nil, err
	}
	return slices.Concat(
		rowFindings(scanned.packages, mapped.Rows, parsed.mapName),
		concernRowFindings(&mapped),
		concernFindings(scanned.packages, &mapped),
		harnessFindings(mapped.Rows, guards),
		sizeFindings(scanned.packages, mapped.Rows),
		envFindings(scanned.envNames, scanned.literals),
		scanned.envInCmd,
		unlisted,
	), nil
}

func warningKey(key string) bool {
	kind, _, _ := strings.Cut(key, kindSeparator)
	return slices.Contains(warningKinds(), findingKind(kind))
}

func keyed(lines []string) map[string]int {
	counts := map[string]int{}
	for _, line := range lines {
		key, _, _ := strings.Cut(line, locationMark)
		counts[key]++
	}
	return counts
}

func resolve(root, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(root, path)
}

func printMap(stdout, stderr io.Writer, lines []string) int {
	for _, line := range lines {
		if _, err := fmt.Fprintln(stdout, line); err != nil {
			return report.Usage(stderr, err)
		}
	}
	return report.ExitClean
}
