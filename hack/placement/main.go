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
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	toolName        = "placement"
	defaultMap      = "hack/placement.map"
	defaultGolangci = ".golangci.yml"
	locationMark    = " at "
	kindSeparator   = " "
)

var (
	errUsage      = errors.New("usage: placement [-gen] [-checklist f] [-map f] [-golangci f] [-allow f] <root>")
	errConcernRow = errors.New("concern row needs concern=, owner=, check= and reviewer=")
	errNoDir      = errors.New("row without dir")
)

type options struct {
	allow         *allowfile.Flags
	checklistPath string
	golangciPath  string
	mapPath       string
	mapName       string
	generate      bool
	root          string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	if parsed.checklistPath != "" {
		return checklistMode(context.Background(), &parsed, stdout, stderr)
	}
	if parsed.generate {
		return generateMode(&parsed, stdout, stderr)
	}
	return allowfile.Tool{
		Name:  allowfile.Placement,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			counts, err := treeMeasure(&parsed)
			return allowfile.Measurement{
				Counts: counts,
			}, err
		},
		Advisory: warningKey,
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet(toolName, flag.ContinueOnError)
	set.SetOutput(stderr)
	generate := set.Bool("gen", false, "print a map for the tree instead of checking it")
	mapPath := set.String("map", defaultMap, "map file, relative to root")
	golangci := set.String("golangci", defaultGolangci, "golangci config, relative to root")
	allow := allowfile.Register(set, "<finding key> <count> — <reason>")
	checklistPath := set.String("checklist", "", "checklist.out: check only the reviewer answers against the map")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("placement flags: %w", err)
	}
	if allow.Named {
		return options{
			allow: allow,
		}, nil
	}
	if set.NArg() != 1 {
		return options{}, errUsage
	}
	root, err := load.Absolute(set.Arg(0))
	return options{
		allow:         allow,
		checklistPath: *checklistPath,
		golangciPath:  resolve(root, *golangci),
		mapPath:       resolve(root, *mapPath),
		mapName:       *mapPath,
		generate:      *generate,
		root:          root,
	}, err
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
	mapped, err := readMap(parsed.mapPath)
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
		rowFindings(scanned.packages, mapped.rows, parsed.mapName),
		concernRowFindings(&mapped),
		concernFindings(scanned.packages, &mapped),
		harnessFindings(mapped.rows, guards),
		sizeFindings(scanned.packages, mapped.rows),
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
