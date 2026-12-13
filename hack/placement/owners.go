package main

import (
	"context"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const (
	packagePrefix = "./"
	nullByte      = "\x00"
)

type ownerPackages struct {
	packages []string
	missing  []string
}

func ownersMode(ctx context.Context, parsed *options, stdout, stderr io.Writer) int {
	return report.Run(stderr, stderr, func() (report.Verdict, error) {
		owners, err := readOwners(ctx, parsed)
		if err != nil {
			return report.Verdict{}, err
		}
		return report.Verdict{
			Failing: owners.missing,
		}, printOwners(stdout, owners.packages)
	})
}

func readOwners(ctx context.Context, parsed *options) (ownerPackages, error) {
	mapped, err := placementmap.Read(parsed.mapPath)
	if err != nil {
		return ownerPackages{}, err
	}
	content, err := os.ReadFile(filepath.Clean(parsed.ownersPath))
	if err != nil {
		return ownerPackages{}, err
	}
	files, err := nonIgnoredPackageFiles(ctx, parsed.root)
	if err != nil {
		return ownerPackages{}, err
	}
	scanned := scannedFiles{
		root:  parsed.root,
		files: files,
		dirs:  lo.SliceToMap(slices.Collect(maps.Keys(files)), dirOf),
	}
	changed := lo.Filter(strings.Fields(string(content)), func(name string, _ int) bool {
		return scanned.dirs[path.Dir(name)]
	})
	return scanned.ownersOf(changed, mapped.Rows, parsed.mapName), nil
}

func nonIgnoredPackageFiles(ctx context.Context, root string) (map[string]string, error) {
	files, err := load.PackageFiles(ctx, root)
	if err != nil {
		return nil, err
	}
	ignored, err := ignoredFiles(ctx, root)
	if err != nil {
		return nil, err
	}
	maps.DeleteFunc(files, func(name, _ string) bool {
		return ignored[name]
	})
	return files, nil
}

func ignoredFiles(ctx context.Context, root string) (map[string]bool, error) {
	output, err := gitx.Output(ctx, root, "", "ls-files", "-z", "--others", "--ignored", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	ignored := map[string]bool{}
	for name := range strings.SplitSeq(string(output), nullByte) {
		ignored[name] = true
	}
	return ignored, nil
}

func printOwners(stdout io.Writer, packages []string) error {
	return printLines(stdout, lo.Map(packages, func(dir string, _ int) string {
		return packagePrefix + dir
	}))
}

func printLines(stdout io.Writer, lines []string) error {
	for _, each := range lines {
		if _, err := fmt.Fprintln(stdout, each); err != nil {
			return err
		}
	}
	return nil
}

type scannedFiles struct {
	root  string
	files map[string]string
	dirs  map[string]bool
}

func dirOf(name string) (string, bool) {
	return path.Dir(name), true
}

func (s scannedFiles) ownersOf(files []string, rows map[string]*placementmap.Row, mapName string) ownerPackages {
	dirs := changedDirs(files)
	return ownerPackages{
		packages: lo.Filter(dirs, func(dir string, _ int) bool {
			mapped := rows[dir]
			return mapped != nil && mapped.Layer != placementmap.LayerHarness
		}),
		missing: lo.FilterMap(dirs, func(dir string, _ int) (string, bool) {
			_, mapped := rows[dir]
			return missingRow(dir, mapName), !mapped && slices.ContainsFunc(files, s.rowSource(dir))
		}),
	}
}

func (s scannedFiles) rowSource(dir string) func(string) bool {
	return func(name string) bool {
		return path.Dir(name) == dir && placementmap.NeedsRow(name, s.outsideScan(name))
	}
}

func (s scannedFiles) outsideScan(name string) bool {
	full := filepath.Join(s.root, name)
	if _, scanned := s.files[name]; !scanned {
		_, err := os.Lstat(full)
		return err == nil || repopath.GeneratedPath(name)
	}
	file, err := parser.ParseFile(token.NewFileSet(), full, nil, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return repopath.GeneratedPath(name)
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
