package main

import (
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/samber/lo"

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
	return ownersOf(strings.Fields(string(content)), mapped.Rows, parsed.mapName), nil
}

func printOwners(stdout io.Writer, packages []string) error {
	for _, each := range packages {
		if _, err := fmt.Fprintln(stdout, packagePrefix+each); err != nil {
			return err
		}
	}
	return nil
}

func ownersOf(files []string, rows map[string]*placementmap.Row, mapName string) ownerPackages {
	var owners ownerPackages
	for _, dir := range changedDirs(files) {
		mapped, ok := rows[dir]
		if !ok {
			owners.missing = append(owners.missing, unmappedOwner(dir, mapName)...)
			continue
		}
		if mapped.Layer != placementmap.LayerHarness {
			owners.packages = append(owners.packages, dir)
		}
	}
	return owners
}

func unmappedOwner(dir, mapName string) []string {
	kind := placementmap.LayerOf(dir)
	if kind == placementmap.LayerHarness || kind == placementmap.LayerUnknown {
		return nil
	}
	return []string{missingRow(dir, mapName)}
}

func changedDirs(files []string) []string {
	dirs := lo.Uniq(lo.Map(files, func(name string, _ int) string {
		return path.Dir(name)
	}))
	slices.Sort(dirs)
	return dirs
}
