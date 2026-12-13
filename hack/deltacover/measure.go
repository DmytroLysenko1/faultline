package main

import (
	"fmt"
	"go/ast"
	"path"
	"path/filepath"

	"golang.org/x/tools/cover"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const (
	perIterationDelta = 100
	targetGone        = "deltacover target gone in the measured tree: "
	noBlock           = "deltacover target has no covered block: "
	notPerIteration   = "deltacover a block of the target ran fewer than %d more times between the two profiles: %s delta %d"
)

type lineSpan struct {
	first int
	last  int
}

type located struct {
	file string
	span lineSpan
}

type blockKey struct {
	file      string
	startLine int
	startCol  int
	endLine   int
	endCol    int
}

func counts(profilePath string) (map[blockKey]int, error) {
	profiles, err := cover.ParseProfiles(filepath.Clean(profilePath))
	if err != nil {
		return nil, fmt.Errorf("coverprofile %s: %w", profilePath, err)
	}
	found := map[blockKey]int{}
	for _, profile := range profiles {
		for _, block := range profile.Blocks {
			key := blockKey{
				file:      profile.FileName,
				startLine: block.StartLine,
				startCol:  block.StartCol,
				endLine:   block.EndLine,
				endCol:    block.EndCol,
			}
			found[key] += block.Count
		}
	}
	return found, nil
}

func spans(packages []load.Package) map[string]located {
	found := map[string]located{}
	for index := range packages {
		addPackageSpans(found, &packages[index])
	}
	return found
}

func addPackageSpans(found map[string]located, pkg *load.Package) {
	for index, file := range pkg.Files {
		if !repopath.TestFile(pkg.Names[index]) {
			addSpans(found, pkg, file, path.Join(pkg.Path, path.Base(pkg.Names[index])))
		}
	}
}

func addSpans(found map[string]located, pkg *load.Package, file *ast.File, name string) {
	for _, function := range funcDecls(file) {
		found[funcKey(function)] = located{
			file: name,
			span: lineSpan{
				first: pkg.Fset.Position(function.Body.Pos()).Line,
				last:  pkg.Fset.Position(function.Body.End()).Line,
			},
		}
	}
}

func check(measured measurement, targets []target) []string {
	found := spans(measured.packages)
	var lines []string
	for _, each := range targets {
		where, present := found[each.name]
		if present {
			lines = append(lines, perIteration(each.name, where, measured)...)
			continue
		}
		if !each.added {
			lines = append(lines, targetGone+each.name)
		}
	}
	return lines
}

func perIteration(name string, where located, measured measurement) []string {
	blocks := 0
	worst := perIterationDelta
	for key, count := range measured.large {
		if !where.holds(key) {
			continue
		}
		blocks++
		worst = min(worst, count-measured.small[key])
	}
	if blocks == 0 {
		return []string{noBlock + name}
	}
	if worst < perIterationDelta {
		return []string{fmt.Sprintf(notPerIteration, perIterationDelta, name, worst)}
	}
	return nil
}

func (l located) holds(key blockKey) bool {
	return key.file == l.file && key.startLine >= l.span.first && key.endLine <= l.span.last
}
