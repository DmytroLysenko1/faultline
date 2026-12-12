package main

import (
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

const (
	countField = 2
	mapRowAt   = 2
	mapFieldAt = 3
)

func tighterWhenAdded() []string {
	return []string{
		"linters.enable[]",
		"linters.settings.forbidigo.forbid[]",
	}
}

func tighterWhenRemoved() []string {
	return []string{
		"linters.disable[]",
		"linters.exclusions.rules[]",
		"linters.exclusions.paths[]",
		"linters.exclusions.presets[]",
		"issues.exclude-rules[]",
		"issues.exclude[]",
		"issues.exclude-dirs[]",
		"issues.exclude-files[]",
	}
}

func tightening(entry, from, to string, base ledger) bool {
	switch familyOf(entry) {
	case familyAllow, familyNolint, familyGoleak, familyAccepted:
		return shrinks(from, to)
	case familyTool, familyToolTest, familyMake, familyCI, familyRequired:
		return guardTightening(entry, from, to)
	case familyGolangci:
		return golangciChangeTightens(entry, from, to)
	case familyMap:
		return mapTightening(entry, from, to, base)
	}
	return false
}

func guardTightening(entry, from, to string) bool {
	kind := familyOf(entry)
	if kind == familyToolTest {
		return grows(from, to)
	}
	return kind == familyRequired && from == absent
}

func golangciChangeTightens(entry, from, to string) bool {
	if strings.Fields(entry)[countField] == depguardDeny {
		return grows(from, to)
	}
	return golangciTightening(entry, from, to)
}

func grows(from, to string) bool {
	if from == absent {
		return true
	}
	before, beforeErr := strconv.Atoi(from)
	after, afterErr := strconv.Atoi(to)
	return beforeErr == nil && afterErr == nil && after > before
}

func shrinks(from, to string) bool {
	if to == absent {
		return true
	}
	before, beforeErr := strconv.Atoi(from)
	after, afterErr := strconv.Atoi(to)
	return beforeErr == nil && afterErr == nil && after < before
}

func golangciTightening(entry, from, to string) bool {
	fields := strings.Fields(entry)
	if len(fields) <= countField+1 || !strings.HasSuffix(fields[countField], listMark) {
		return false
	}
	path := fields[countField]
	if shrinks(from, to) {
		return listShrinkTightens(path)
	}
	return listGrowthTightens(path)
}

func listShrinkTightens(path string) bool {
	return slices.Contains(tighterWhenRemoved(), path)
}

func listGrowthTightens(path string) bool {
	return slices.Contains(tighterWhenAdded(), path)
}

func mapTightening(entry, from, to string, base ledger) bool {
	fields := strings.Fields(entry)
	if len(fields) <= mapFieldAt {
		return false
	}
	row := fields[mapRowAt]
	if strings.HasPrefix(row, placementmap.ConcernKey+placementmap.ValueMark) {
		return from == absent
	}
	newRow := base.value(key(familyMap, placementmap.Path, row, placementmap.LayerKey)) == absent
	return newRow || rowFieldTightens(fields[mapFieldAt], from, to)
}

func rowFieldTightens(field, from, to string) bool {
	switch field {
	case placementmap.ConcernKey:
		return to == absent
	case placementmap.MaxKey:
		return shrinks(from, to)
	case placementmap.SplitKey:
		return to == absent
	}
	return false
}
