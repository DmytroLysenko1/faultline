package placementmap

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

type Layer string

const (
	LayerCmd            Layer = "cmd"
	LayerDomain         Layer = "domain"
	LayerApplication    Layer = "application"
	LayerInfrastructure Layer = "infrastructure"
	LayerInterfaces     Layer = "interfaces"
	LayerCli            Layer = "cli"
	LayerShared         Layer = "pkg"
	LayerHarness        Layer = "test"
	LayerTool           Layer = "hack"
	LayerUnknown        Layer = "unknown"
)

const (
	InternalRoot  = "internal"
	ConcernKey    = "concern"
	OwnerKey      = "owner"
	CheckKey      = "check"
	ReviewerKey   = "reviewer"
	LayerKey      = "layer"
	ConcernsKey   = "concerns"
	SplitKey      = "split-plan"
	MaxKey        = "max"
	ValueMark     = "="
	ListSeparator = ","
	Path          = "hack/placement.map"
)

const (
	pathSlash = "/"
)

var (
	ErrConcernRow = errors.New("concern row needs concern=, owner=, check= and reviewer=")
	ErrNoDir      = errors.New("row without dir")
	ErrNotPair    = errors.New("field is not key=value")
	ErrUnknownKey = errors.New("unknown key")
	ErrBadLayer   = errors.New("layer= is not a known layer")
	ErrDuplicate  = errors.New("dir has a row already")
)

type Concern string

type Row struct {
	Dir      string
	Layer    Layer
	Concerns []Concern
	Split    string
	MaxLines int
	Line     int
}

type ConcernRow struct {
	Concern  Concern
	Owner    string
	Check    string
	Reviewer string
	Line     int
}

type Map struct {
	Rows     map[string]*Row
	Concerns []ConcernRow
}

func LayerOf(dir string) Layer {
	parts := strings.Split(dir, pathSlash)
	switch {
	case load.Harness(dir):
		return LayerHarness
	case parts[0] == InternalRoot && len(parts) > 1:
		return knownLayer(parts[1], internalLayers())
	}
	return knownLayer(parts[0], topLayers())
}

func NeedsRow(name string, generated bool) bool {
	return !load.TestFile(name) && !generated
}

func topLayers() []Layer {
	return []Layer{LayerCmd, LayerTool, LayerShared}
}

func internalLayers() []Layer {
	return []Layer{LayerDomain, LayerApplication, LayerInfrastructure, LayerInterfaces, LayerCli}
}

func knownLayer(name string, known []Layer) Layer {
	if slices.Contains(known, Layer(name)) {
		return Layer(name)
	}
	return LayerUnknown
}

func (p *Map) Declared(dir string) []Concern {
	if mapped, ok := p.Rows[dir]; ok {
		return mapped.Concerns
	}
	return nil
}

func Read(path string) (Map, error) {
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return Map{}, err
	}
	return Parse(path, content)
}

func Parse(name string, content []byte) (Map, error) {
	mapped := Map{
		Rows: map[string]*Row{},
	}
	for index, text := range strings.Split(string(content), "\n") {
		if err := mapped.add(strings.Fields(text), index+1); err != nil {
			return Map{}, fmt.Errorf("%s:%d: %w", name, index+1, err)
		}
	}
	return mapped, nil
}

func (p *Map) add(fields []string, line int) error {
	if allowfile.Blank(fields) {
		return nil
	}
	if strings.HasPrefix(fields[0], ConcernKey+ValueMark) {
		parsed, err := parseConcernRow(fields, line)
		p.Concerns = append(p.Concerns, parsed)
		return err
	}
	parsed, err := parseRow(fields, line)
	if err != nil {
		return err
	}
	if _, listed := p.Rows[parsed.Dir]; listed {
		return fmt.Errorf("%s: %w", parsed.Dir, ErrDuplicate)
	}
	p.Rows[parsed.Dir] = &parsed
	return nil
}

func parseConcernRow(fields []string, line int) (ConcernRow, error) {
	values := map[string]string{}
	for _, field := range fields {
		key, value, err := pairOf(field, concernKeys())
		if err != nil {
			return ConcernRow{}, err
		}
		values[key] = value
	}
	parsed := ConcernRow{
		Concern:  Concern(values[ConcernKey]),
		Owner:    values[OwnerKey],
		Check:    values[CheckKey],
		Reviewer: values[ReviewerKey],
		Line:     line,
	}
	return parsed, parsed.complete()
}

func (c ConcernRow) complete() error {
	if c.Concern == "" || c.Owner == "" || c.Check == "" || c.Reviewer == "" {
		return ErrConcernRow
	}
	return nil
}

func parseRow(fields []string, line int) (Row, error) {
	if strings.Contains(fields[0], ValueMark) {
		return Row{}, ErrNoDir
	}
	parsed := Row{
		Dir:  fields[0],
		Line: line,
	}
	for _, field := range fields[1:] {
		if err := parsed.setField(field); err != nil {
			return Row{}, err
		}
	}
	if !slices.Contains(mappedLayers(), parsed.Layer) {
		return Row{}, fmt.Errorf("%s %q: %w", parsed.Dir, parsed.Layer, ErrBadLayer)
	}
	return parsed, nil
}

func (r *Row) setField(field string) error {
	key, value, err := pairOf(field, rowKeys())
	if err != nil {
		return err
	}
	return r.set(key, value)
}

func pairOf(field string, keys []string) (string, string, error) {
	key, value, paired := strings.Cut(field, ValueMark)
	if !paired {
		return "", "", fmt.Errorf("%q: %w", field, ErrNotPair)
	}
	if !slices.Contains(keys, key) {
		return "", "", fmt.Errorf("%q: %w", key, ErrUnknownKey)
	}
	return key, value, nil
}

func rowKeys() []string {
	return []string{LayerKey, ConcernsKey, SplitKey, MaxKey}
}

func concernKeys() []string {
	return []string{ConcernKey, OwnerKey, CheckKey, ReviewerKey}
}

func mappedLayers() []Layer {
	return slices.Concat(topLayers(), internalLayers(), []Layer{LayerHarness})
}

func (r *Row) set(key, value string) error {
	switch key {
	case LayerKey:
		r.Layer = Layer(value)
	case ConcernsKey:
		r.Concerns = concernList(value)
	case SplitKey:
		r.Split = value
	case MaxKey:
		return r.setMax(value)
	}
	return nil
}

func (r *Row) setMax(value string) error {
	number, err := strconv.Atoi(value)
	r.MaxLines = number
	return err
}

func concernList(value string) []Concern {
	var concerns []Concern
	for each := range strings.SplitSeq(value, ListSeparator) {
		concerns = append(concerns, Concern(each))
	}
	return concerns
}
