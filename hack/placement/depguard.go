package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const (
	modulePath   = "github.com/DmytroLysenko1/faultline/"
	allFiles     = "$all"
	notTestFiles = "!$test"
	internalTree = placementmap.InternalRoot + repopath.Slash
	sharedTree   = string(placementmap.LayerShared) + repopath.Slash
)

type golangciFile struct {
	Linters golangciLinters `yaml:"linters"`
}

type golangciLinters struct {
	Settings golangciSettings `yaml:"settings"`
}

type golangciSettings struct {
	Depguard depguardSettings `yaml:"depguard"`
}

type depguardSettings struct {
	Rules map[string]depguardRule `yaml:"rules"`
}

type depguardRule struct {
	Files []string       `yaml:"files"`
	Deny  []depguardDeny `yaml:"deny"`
}

type depguardDeny struct {
	Pkg string `yaml:"pkg"`
}

type harnessGuards []string

func depguardHarness(path string) (harnessGuards, error) {
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	var config golangciFile
	if err := yaml.Unmarshal(content, &config); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var guards harnessGuards
	rules := config.Linters.Settings.Depguard.Rules
	for _, name := range slices.Sorted(maps.Keys(rules)) {
		guards = append(guards, rules[name].guarded()...)
	}
	slices.Sort(guards)
	return slices.Compact(guards), nil
}

func (r depguardRule) guarded() []string {
	if !slices.Contains(r.Files, allFiles) || !slices.Contains(r.Files, notTestFiles) {
		return nil
	}
	var dirs []string
	for _, deny := range r.Deny {
		if dir, inModule := strings.CutPrefix(deny.Pkg, modulePath); inModule {
			dirs = append(dirs, dir)
		}
	}
	return dirs
}

func within(dir, parent string) bool {
	return dir == parent || strings.HasPrefix(dir, parent+repopath.Slash)
}

func (g harnessGuards) covers(dir string) bool {
	return slices.ContainsFunc(g, func(guarded string) bool {
		return within(dir, guarded)
	})
}

func treeHarness(r *placementmap.Row) bool {
	inTree := strings.HasPrefix(r.Dir, internalTree) || strings.HasPrefix(r.Dir, sharedTree)
	return r.Layer == placementmap.LayerHarness && inTree
}

func harnessFindings(rows map[string]*placementmap.Row, guards harnessGuards) []string {
	return slices.Concat(unguardedHarness(rows, guards), guardsWithoutHarness(rows, guards))
}

func unguardedHarness(rows map[string]*placementmap.Row, guards harnessGuards) []string {
	var lines []string
	for dir, mapped := range rows {
		if treeHarness(mapped) && !guards.covers(dir) {
			lines = append(lines, finding(kindHarnessNotGuarded, dir))
		}
	}
	return lines
}

func guardsWithoutHarness(rows map[string]*placementmap.Row, guards harnessGuards) []string {
	var lines []string
	for _, guarded := range guards {
		if !guardsHarnessRow(rows, guarded) {
			lines = append(lines, finding(kindGuardNotHarness, guarded))
		}
	}
	return lines
}

func guardsHarnessRow(rows map[string]*placementmap.Row, guarded string) bool {
	for dir, mapped := range rows {
		if mapped.Layer == placementmap.LayerHarness && within(dir, guarded) {
			return true
		}
	}
	return false
}
