package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/samber/lo"
	"go.yaml.in/yaml/v3"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

const (
	usesLinter    = "golangci"
	commentTrim   = "/ "
	goleakImport  = "go.uber.org/goleak"
	ignorePrefix  = "Ignore"
	dotImport     = "."
	nolintAll     = "all"
	nolintPrefix  = "nolint:"
	nolintTrailer = "//"
	listSeparator = ","
	pathSeparator = "/"
	stepName      = "name"
	stepRun       = "run"
	stepUses      = "uses"
	allMatches    = -1
)

type workflow struct {
	Jobs map[string]struct {
		Steps []map[string]any `yaml:"steps"`
	} `yaml:"jobs"`
}

func guardRunMarks() []string {
	return []string{"make ", "golangci", "hack/", "go vet", "go test"}
}

func hackToken() *regexp.Regexp {
	return regexp.MustCompile(`hack/[A-Za-z0-9_./-]+`)
}

func nolintLine() *regexp.Regexp {
	return regexp.MustCompile(`^nolint( |:|$)`)
}

func (b *builder) addMakefile() ([]string, error) {
	if _, found, err := b.tree.read(makefilePath); err != nil || !found {
		return nil, err
	}
	plan, err := b.tree.plan()
	if err != nil {
		return nil, err
	}
	b.entries[key(familyMake, makefilePath, executionKey)] = digest([]byte(strings.Join(plan.execution, lineBreak)))
	for _, name := range plan.order {
		b.entries[key(familyMake, makefilePath, escape(name))] = plan.targets[name].digest()
	}
	return plan.tokens(), nil
}

func (b *builder) addWorkflow(name string) ([]string, error) {
	content, err := b.read(name)
	if err != nil {
		return nil, err
	}
	var parsed workflow
	if err := yaml.Unmarshal(content, &parsed); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	var tokens []string
	for job, definition := range parsed.Jobs {
		stepTokens, err := b.addSteps(name, job, definition.Steps)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, stepTokens...)
	}
	return tokens, nil
}

func (b *builder) addSteps(name, job string, steps []map[string]any) ([]string, error) {
	var tokens []string
	for index, step := range steps {
		if !guardStep(step) {
			continue
		}
		encoded, err := json.Marshal(step)
		if err != nil {
			return nil, fmt.Errorf("%s %s step %d: %w", name, job, index, err)
		}
		b.entries[key(familyCI, name, job, stepLabel(step[stepName], index))] = digest(encoded)
		tokens = append(tokens, hackTokensOf(fmt.Sprint(step[stepRun]))...)
	}
	return tokens, nil
}

func hackTokensOf(text string) []string {
	return lo.Map(hackToken().FindAllString(text, allMatches), func(each string, _ int) string {
		return path.Clean(each)
	})
}

func stepLabel(name any, index int) string {
	if name == nil {
		return strconv.Itoa(index)
	}
	return fmt.Sprint(name)
}

func guardStep(step map[string]any) bool {
	run := fmt.Sprint(step[stepRun])
	uses := fmt.Sprint(step[stepUses])
	return strings.Contains(uses, usesLinter) || slices.ContainsFunc(guardRunMarks(), func(mark string) bool {
		return strings.Contains(run, mark)
	})
}

func (b *builder) addGo(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	file, err := parser.ParseFile(token.NewFileSet(), name, content, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	b.addNolint(name, file)
	b.addGoleak(name, file)
	return nil
}

func (b *builder) addNolint(name string, file *ast.File) {
	nolint := nolintLine()
	for _, group := range file.Comments {
		for _, comment := range group.List {
			b.addLinters(name, nolintLinters(nolint, comment.Text))
		}
	}
}

func (b *builder) addLinters(name string, linters []string) {
	for _, linter := range linters {
		b.entries.add(key(familyNolint, name, linter))
	}
}

func (b *builder) addGoleak(name string, file *ast.File) {
	goleakName := importName(file, goleakImport)
	if goleakName == "" {
		return
	}
	counter := goleakCounter{
		builder:    b,
		file:       name,
		goleakName: goleakName,
	}
	ast.Inspect(file, counter.visit)
}

type goleakCounter struct {
	builder    *builder
	file       string
	goleakName string
}

func (c goleakCounter) visit(node ast.Node) bool {
	switch reference := node.(type) {
	case *ast.SelectorExpr:
		return c.visitSelector(reference)
	case *ast.Ident:
		c.count(reference.Name, c.goleakName == dotImport)
	}
	return true
}

func (c goleakCounter) visitSelector(selector *ast.SelectorExpr) bool {
	receiver, isIdent := selector.X.(*ast.Ident)
	if isIdent && receiver.Name == c.goleakName {
		c.count(selector.Sel.Name, true)
		return false
	}
	ast.Inspect(selector.X, c.visit)
	return false
}

func (c goleakCounter) count(name string, fromGoleak bool) {
	if fromGoleak && isIgnore(name) {
		c.builder.entries.add(key(familyGoleak, c.file, name))
	}
}

func isIgnore(name string) bool {
	return strings.HasPrefix(name, ignorePrefix)
}

func importName(file *ast.File, importPath string) string {
	for _, spec := range file.Imports {
		if spec.Path.Value != strconv.Quote(importPath) {
			continue
		}
		if spec.Name != nil {
			return spec.Name.Name
		}
		return path.Base(importPath)
	}
	return ""
}

func nolintLinters(nolint *regexp.Regexp, comment string) []string {
	text := strings.TrimLeft(comment, commentTrim)
	if !nolint.MatchString(text) {
		return nil
	}
	if strings.HasPrefix(text, nolintPrefix+nolintAll) || !strings.HasPrefix(text, nolintPrefix) {
		return []string{nolintAll}
	}
	text, _, _ = strings.Cut(text, nolintTrailer)
	return namedLinters(strings.TrimPrefix(text, nolintPrefix))
}

func namedLinters(list string) []string {
	var linters []string
	for item := range strings.SplitSeq(list, listSeparator) {
		linter := strings.ToLower(strings.TrimSpace(item))
		if linter == nolintAll {
			return []string{nolintAll}
		}
		linters = append(linters, linter)
	}
	return lo.Compact(linters)
}

func (b *builder) addPlacement(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	mapped, err := placementmap.Parse(name, content)
	if err != nil {
		return err
	}
	for _, each := range mapped.Concerns {
		b.addConcernRow(each)
	}
	for _, each := range mapped.Rows {
		b.addRow(each)
	}
	return nil
}

func (b *builder) addConcernRow(row placementmap.ConcernRow) {
	name := placementmap.ConcernKey + placementmap.ValueMark + string(row.Concern)
	b.entries[key(familyMap, placementmap.Path, name, placementmap.OwnerKey)] = row.Owner
	b.entries[key(familyMap, placementmap.Path, name, placementmap.CheckKey)] = row.Check
	b.entries[key(familyMap, placementmap.Path, name, placementmap.ReviewerKey)] = row.Reviewer
}

func (b *builder) addRow(row *placementmap.Row) {
	b.entries[key(familyMap, placementmap.Path, row.Dir, placementmap.LayerKey)] = string(row.Layer)
	for _, each := range row.Concerns {
		b.entries[key(familyMap, placementmap.Path, row.Dir, placementmap.ConcernKey, string(each))] = singleEntry
	}
	if row.Split != "" {
		b.entries[key(familyMap, placementmap.Path, row.Dir, placementmap.SplitKey)] = row.Split
	}
	if row.MaxLines != 0 {
		b.entries[key(familyMap, placementmap.Path, row.Dir, placementmap.MaxKey)] = strconv.Itoa(row.MaxLines)
	}
}

func (b *builder) addRequired(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(content), lineBreak) {
		fields := strings.Fields(line)
		if !allowfile.Blank(fields) {
			b.entries[key(familyRequired, requiredPath, fields...)] = singleEntry
		}
	}
	return nil
}
