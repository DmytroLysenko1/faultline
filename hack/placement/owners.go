package main

import (
	"fmt"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	packagePrefix = "./"
)

type ownerPackages struct {
	packages []string
	missing  []string
}

func ownersMode(parsed *options, stdout, stderr io.Writer) int {
	return report.Run(stderr, stderr, func() (report.Verdict, error) {
		owners, err := readOwners(parsed)
		if err != nil {
			return report.Verdict{}, err
		}
		return report.Verdict{
			Failing: owners.missing,
		}, printOwners(stdout, owners.packages)
	})
}

func readOwners(parsed *options) (ownerPackages, error) {
	mapped, err := placementmap.Read(parsed.mapPath)
	if err != nil {
		return ownerPackages{}, err
	}
	content, err := os.ReadFile(filepath.Clean(parsed.ownersPath))
	if err != nil {
		return ownerPackages{}, err
	}
	packages, err := load.PackageDirs(parsed.root)
	if err != nil {
		return ownerPackages{}, err
	}
	changed := lo.Filter(strings.Fields(string(content)), func(name string, _ int) bool {
		return packages[path.Dir(name)]
	})
	return ownersOf(parsed.root, changed, mapped.Rows, parsed.mapName), nil
}

func printOwners(stdout io.Writer, packages []string) error {
	for _, each := range packages {
		if _, err := fmt.Fprintln(stdout, packagePrefix+each); err != nil {
			return err
		}
	}
	return nil
}

func ownersOf(root string, files []string, rows map[string]*placementmap.Row, mapName string) ownerPackages {
	dirs := changedDirs(files)
	return ownerPackages{
		packages: lo.Filter(dirs, func(dir string, _ int) bool {
			mapped := rows[dir]
			return mapped != nil && mapped.Layer != placementmap.LayerHarness
		}),
		missing: lo.FilterMap(dirs, func(dir string, _ int) (string, bool) {
			_, mapped := rows[dir]
			return missingRow(dir, mapName), !mapped && slices.ContainsFunc(files, rowSource(root, dir))
		}),
	}
}

func rowSource(root, dir string) func(string) bool {
	return func(name string) bool {
		return path.Dir(name) == dir && placementmap.NeedsRow(name, outsideScan(root, name))
	}
}

func outsideScan(root, name string) bool {
	full := filepath.Join(root, name)
	matched, err := build.Default.MatchFile(filepath.Dir(full), filepath.Base(full))
	if err != nil {
		return load.GeneratedPath(name)
	}
	if !matched {
		return true
	}
	file, err := parser.ParseFile(token.NewFileSet(), full, nil, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return load.GeneratedPath(name)
	}
	return load.Generated(name, file)
}

func changedDirs(files []string) []string {
	dirs := lo.Uniq(lo.Map(files, func(name string, _ int) string {
		return path.Dir(name)
	}))
	slices.Sort(dirs)
	return dirs
}
