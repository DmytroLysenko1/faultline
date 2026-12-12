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
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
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
	decimalDigits = "0123456789"
	Path          = "hack/placement.map"
)

const (
	ConcernTimer          Concern = "timer"
	ConcernRetry          Concern = "retry"
	ConcernSpawn          Concern = "spawn"
	ConcernClassification Concern = "classification"
	ConcernExit           Concern = "os-exit"
	ConcernEnvRead        Concern = "env-read"
	ConcernRule           Concern = "rule"
	ConcernHarness        Concern = "harness"
	ConcernWiring         Concern = "wiring"
	ConcernSignal         Concern = "signal"
	ConcernExitMap        Concern = "exit-map"
	ConcernCli            Concern = "cli"
	ConcernRender         Concern = "render"
	ConcernBudget         Concern = "budget"
	ConcernExitCode       Concern = "exit-code"
	ConcernOrchestration  Concern = "orchestration"
	ConcernReadiness      Concern = "readiness"
	ConcernHint           Concern = "hint"
	ConcernExitEvent      Concern = "exit-event"
	ConcernBounds         Concern = "bounds"
	ConcernRestoreOrder   Concern = "restore-order"
	ConcernStopOrder      Concern = "stop-order"
	ConcernGrammar        Concern = "grammar"
	ConcernSizing         Concern = "sizing"
)

var (
	ErrConcernRow  = errors.New("concern row needs concern=, owner=, check= and reviewer=")
	ErrNoDir       = errors.New("row without dir")
	ErrNotPair     = errors.New("field is not key=value")
	ErrUnknownKey  = errors.New("unknown key")
	ErrBadLayer    = errors.New("layer= is not a known layer")
	ErrDuplicate   = errors.New("dir has a row already")
	ErrRepeated    = errors.New("key repeated in one row")
	ErrEmpty       = errors.New("key without a value")
	ErrNotDecimal  = errors.New("max= is not a plain decimal number")
	ErrLeadingZero = errors.New("max= starts with a zero")
	ErrTooLarge    = errors.New("max= does not fit an int")
	ErrConcern     = errors.New("not a known concern")
	ErrListedTwice = errors.New("concern listed twice in one row")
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
	parts := strings.Split(dir, repopath.Slash)
	switch {
	case repopath.Harness(dir):
		return LayerHarness
	case parts[0] == InternalRoot && len(parts) > 1:
		return knownLayer(parts[1], internalLayers())
	}
	return knownLayer(parts[0], topLayers())
}

func NeedsRow(name string, generated bool) bool {
	return !repopath.TestFile(name) && !generated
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
	values, err := pairsOf(fields, concernKeys())
	if err != nil {
		return ConcernRow{}, err
	}
	if err := knownConcern(Concern(values[ConcernKey])); err != nil {
		return ConcernRow{}, err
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
	values, err := pairsOf(fields[1:], rowKeys())
	if err != nil {
		return Row{}, err
	}
	parsed := Row{
		Dir:  fields[0],
		Line: line,
	}
	if err := parsed.setAll(values); err != nil {
		return Row{}, err
	}
	if !slices.Contains(mappedLayers(), parsed.Layer) {
		return Row{}, fmt.Errorf("%s %q: %w", parsed.Dir, parsed.Layer, ErrBadLayer)
	}
	return parsed, nil
}

func (r *Row) setAll(values map[string]string) error {
	for _, each := range rowKeys() {
		if err := r.setPresent(values, each); err != nil {
			return err
		}
	}
	return nil
}

func (r *Row) setPresent(values map[string]string, key string) error {
	value, present := values[key]
	if !present {
		return nil
	}
	return r.set(key, value)
}

func pairsOf(fields, keys []string) (map[string]string, error) {
	values := map[string]string{}
	for _, field := range fields {
		key, value, err := pairOf(field, keys)
		if err != nil {
			return nil, err
		}
		if _, repeated := values[key]; repeated {
			return nil, fmt.Errorf("%q: %w", key, ErrRepeated)
		}
		values[key] = value
	}
	return values, nil
}

func pairOf(field string, keys []string) (string, string, error) {
	key, value, paired := strings.Cut(field, ValueMark)
	if !paired {
		return "", "", fmt.Errorf("%q: %w", field, ErrNotPair)
	}
	if !slices.Contains(keys, key) {
		return "", "", fmt.Errorf("%q: %w", key, ErrUnknownKey)
	}
	if value == "" {
		return "", "", fmt.Errorf("%q: %w", key, ErrEmpty)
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
		return r.setConcerns(value)
	case SplitKey:
		r.Split = value
	case MaxKey:
		return r.setMax(value)
	}
	return nil
}

func (r *Row) setMax(value string) error {
	if strings.Trim(value, decimalDigits) != "" {
		return fmt.Errorf("%q: %w", value, ErrNotDecimal)
	}
	number, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("%q: %w", value, ErrTooLarge)
	}
	if strconv.Itoa(number) != value {
		return fmt.Errorf("%q: %w", value, ErrLeadingZero)
	}
	r.MaxLines = number
	return nil
}

func (r *Row) setConcerns(value string) error {
	for each := range strings.SplitSeq(value, ListSeparator) {
		if err := knownConcern(Concern(each)); err != nil {
			return err
		}
		if slices.Contains(r.Concerns, Concern(each)) {
			return fmt.Errorf("%q: %w", each, ErrListedTwice)
		}
		r.Concerns = append(r.Concerns, Concern(each))
	}
	return nil
}

func knownConcern(concern Concern) error {
	if slices.Contains(KnownConcerns(), concern) {
		return nil
	}
	return fmt.Errorf("%q: %w", concern, ErrConcern)
}

func AllowedConcerns() map[Layer][]Concern {
	return map[Layer][]Concern{
		LayerCmd:    {ConcernEnvRead, ConcernWiring, ConcernExit, ConcernSignal, ConcernExitMap},
		LayerDomain: {ConcernRule, ConcernExitCode},
		LayerApplication: {
			ConcernRule, ConcernOrchestration, ConcernBudget, ConcernExitCode, ConcernRetry, ConcernReadiness,
			ConcernClassification, ConcernTimer, ConcernSpawn,
		},
		LayerInfrastructure: {
			ConcernRule, ConcernBudget, ConcernRetry, ConcernTimer, ConcernClassification, ConcernHint, ConcernExitCode,
			ConcernSpawn, ConcernRender,
		},
		LayerInterfaces: {
			ConcernRule, ConcernCli, ConcernRender, ConcernBudget, ConcernClassification, ConcernExitCode, ConcernTimer,
			ConcernSpawn,
		},
		LayerCli: {
			ConcernRule, ConcernCli, ConcernRender, ConcernClassification, ConcernExitCode, ConcernTimer, ConcernSpawn,
		},
		LayerShared: {ConcernRule, ConcernTimer, ConcernRender, ConcernClassification, ConcernSpawn},
		LayerHarness: {
			ConcernHarness, ConcernTimer, ConcernSpawn, ConcernClassification, ConcernRetry, ConcernEnvRead, ConcernExit,
		},
		LayerTool: {
			ConcernCli, ConcernEnvRead, ConcernExit, ConcernRender, ConcernTimer, ConcernClassification, ConcernSpawn,
			ConcernRetry,
		},
	}
}

func KnownConcerns() []Concern {
	return []Concern{
		ConcernTimer, ConcernRetry, ConcernSpawn, ConcernClassification, ConcernExit, ConcernEnvRead,
		ConcernRule, ConcernHarness, ConcernWiring, ConcernSignal, ConcernExitMap, ConcernCli,
		ConcernRender, ConcernBudget, ConcernExitCode, ConcernOrchestration, ConcernReadiness, ConcernHint,
		ConcernExitEvent, ConcernBounds, ConcernRestoreOrder, ConcernStopOrder, ConcernGrammar, ConcernSizing,
	}
}
