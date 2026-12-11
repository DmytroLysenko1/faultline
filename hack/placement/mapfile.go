package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

type layer string

const (
	layerCmd            layer = "cmd"
	layerDomain         layer = "domain"
	layerApplication    layer = "application"
	layerInfrastructure layer = "infrastructure"
	layerInterfaces     layer = "interfaces"
	layerCli            layer = "cli"
	layerShared         layer = "pkg"
	layerHarness        layer = "test"
	layerTool           layer = "hack"
	layerUnknown        layer = "unknown"
)

const (
	internalRoot  = "internal"
	concernKey    = "concern"
	ownerKey      = "owner"
	checkKey      = "check"
	reviewerKey   = "reviewer"
	layerKey      = "layer"
	rowInKey      = "row-in"
	concernsKey   = "concerns"
	splitKey      = "split-plan"
	maxKey        = "max"
	valueMark     = "="
	listSeparator = ","
)

type row struct {
	dir      string
	layer    layer
	concerns []concern
	split    string
	maxLines int
	line     int
}

type concernRow struct {
	concern  concern
	owner    string
	check    string
	reviewer string
	line     int
}

type placementMap struct {
	rows     map[string]*row
	concerns []concernRow
}

func layerOf(dir string) layer {
	parts := strings.Split(dir, pathSlash)
	switch {
	case load.Harness(dir):
		return layerHarness
	case parts[0] == internalRoot && len(parts) > 1:
		return knownLayer(parts[1], internalLayers())
	}
	return knownLayer(parts[0], topLayers())
}

func topLayers() []layer {
	return []layer{layerCmd, layerTool, layerShared}
}

func internalLayers() []layer {
	return []layer{layerDomain, layerApplication, layerInfrastructure, layerInterfaces, layerCli}
}

func knownLayer(name string, known []layer) layer {
	if slices.Contains(known, layer(name)) {
		return layer(name)
	}
	return layerUnknown
}

func (p *placementMap) declared(dir string) []concern {
	if mapped, ok := p.rows[dir]; ok {
		return mapped.concerns
	}
	return nil
}

func readMap(path string) (placementMap, error) {
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return placementMap{}, err
	}
	mapped := placementMap{
		rows: map[string]*row{},
	}
	for index, text := range strings.Split(string(content), "\n") {
		if err := mapped.add(strings.Fields(text), index+1); err != nil {
			return placementMap{}, fmt.Errorf("%s:%d: %w", path, index+1, err)
		}
	}
	return mapped, nil
}

func (p *placementMap) add(fields []string, line int) error {
	if allowfile.Blank(fields) {
		return nil
	}
	if strings.HasPrefix(fields[0], concernKey+valueMark) {
		parsed, err := parseConcernRow(fields, line)
		p.concerns = append(p.concerns, parsed)
		return err
	}
	parsed, err := parseRow(fields, line)
	p.rows[parsed.dir] = &parsed
	return err
}

func parseConcernRow(fields []string, line int) (concernRow, error) {
	values := map[string]string{}
	for _, field := range fields {
		key, value, _ := strings.Cut(field, valueMark)
		values[key] = value
	}
	parsed := concernRow{
		concern:  concern(values[concernKey]),
		owner:    values[ownerKey],
		check:    values[checkKey],
		reviewer: values[reviewerKey],
		line:     line,
	}
	return parsed, parsed.complete()
}

func (c concernRow) complete() error {
	if c.concern == "" || c.owner == "" || c.check == "" || c.reviewer == "" {
		return errConcernRow
	}
	return nil
}

func parseRow(fields []string, line int) (row, error) {
	if strings.Contains(fields[0], valueMark) {
		return row{}, errNoDir
	}
	parsed := row{
		dir:  fields[0],
		line: line,
	}
	for _, field := range fields[1:] {
		key, value, _ := strings.Cut(field, valueMark)
		if err := parsed.set(key, value); err != nil {
			return row{}, err
		}
	}
	return parsed, nil
}

func (r *row) set(key, value string) error {
	switch key {
	case layerKey:
		r.layer = layer(value)
	case concernsKey:
		r.concerns = concernList(value)
	case splitKey:
		r.split = value
	case maxKey:
		return r.setMax(value)
	}
	return nil
}

func (r *row) setMax(value string) error {
	number, err := strconv.Atoi(value)
	r.maxLines = number
	return err
}

func concernList(value string) []concern {
	var concerns []concern
	for each := range strings.SplitSeq(value, listSeparator) {
		concerns = append(concerns, concern(each))
	}
	return concerns
}
