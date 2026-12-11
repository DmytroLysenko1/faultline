package main

import (
	"fmt"
	"go/ast"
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

const packagePrefix = "./"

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
	return ownersOf(parsed.root, strings.Fields(string(content)), mapped.Rows, parsed.mapName), nil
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
	var owners ownerPackages
	for _, dir := range changedDirs(files) {
		mapped, ok := rows[dir]
		if mapped != nil && mapped.Layer != placementmap.LayerHarness {
			owners.packages = append(owners.packages, dir)
		}
		if !ok && slices.ContainsFunc(files, rowSource(root, dir)) {
			owners.missing = append(owners.missing, missingRow(dir, mapName))
		}
	}
	return owners
}

func rowSource(root, dir string) func(string) bool {
	return func(name string) bool {
		return path.Dir(name) == dir && placementmap.NeedsRow(name, outsideScan(root, name))
	}
}

func outsideScan(root, name string) bool {
	if load.GeneratedPath(name) {
		return true
	}
	full := filepath.Join(root, name)
	matched, err := build.Default.MatchFile(filepath.Dir(full), filepath.Base(full))
	if err != nil {
		return false
	}
	file, err := parser.ParseFile(token.NewFileSet(), full, nil, parser.PackageClauseOnly|parser.ParseComments)
	return !matched || err == nil && ast.IsGenerated(file)
}

func changedDirs(files []string) []string {
	dirs := lo.Uniq(lo.Map(files, func(name string, _ int) string {
		return path.Dir(name)
	}))
	slices.Sort(dirs)
	return dirs
}
