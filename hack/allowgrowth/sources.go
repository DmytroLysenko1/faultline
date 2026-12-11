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

	"go.yaml.in/yaml/v3"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
)

const (
	concernMark   = "concern="
	fieldLayer    = "layer"
	fieldConcern  = "concern"
	fieldConcerns = "concerns"
	fieldMax      = "max"
	usesLinter    = "golangci"
	commentTrim   = "/ "
	goleakImport  = "go.uber.org/goleak"
	ignorePrefix  = "Ignore"
	nolintAll     = "all"
	valueMark     = "="
	listSeparator = ","
	pathSeparator = "/"
	stepName      = "name"
	stepRun       = "run"
	stepUses      = "uses"
	allMatches    = -1
	firstSubmatch = 1
	concernsAtRow = 1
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
	return regexp.MustCompile(`^nolint(?::(\s*[\w-]+\s*(?:,\s*[\w-]+\s*)*))?(?:\s|$)`)
}

func (b *builder) addMakefile(files []string) (guardTools, error) {
	content, found, err := b.tree.read(makefilePath)
	if err != nil || !found {
		return guardTools{}, err
	}
	targets, err := parseMakefile(string(content), b.read)
	if err != nil {
		return guardTools{}, err
	}
	return b.guarded(b.addRecipes(targets), files)
}

func (b *builder) addRecipes(targets map[string]target) []string {
	var tokens []string
	hackTokens := hackToken()
	for _, name := range guardClosure(targets) {
		current := targets[name]
		recipe := strings.Join(append(slices.Clone(current.prerequisites), current.recipe...), lineBreak)
		b.entries[key(familyMake, makefilePath, name)] = digest([]byte(recipe))
		for _, each := range hackTokens.FindAllString(recipe, allMatches) {
			tokens = append(tokens, path.Clean(each))
		}
	}
	return tokens
}

func (b *builder) addWorkflow(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	var parsed workflow
	if err := yaml.Unmarshal(content, &parsed); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	for job, definition := range parsed.Jobs {
		if err := b.addSteps(name, job, definition.Steps); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) addSteps(name, job string, steps []map[string]any) error {
	for index, step := range steps {
		if !guardStep(step) {
			continue
		}
		encoded, err := json.Marshal(step)
		if err != nil {
			return fmt.Errorf("%s %s step %d: %w", name, job, index, err)
		}
		b.entries[key(familyCI, name, job, stepLabel(step[stepName], index))] = digest(encoded)
	}
	return nil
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
	if strings.HasSuffix(name, testSuffix) {
		b.addGoleak(name, file)
	}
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
	ast.Inspect(file, func(node ast.Node) bool {
		if ignore, ok := goleakIgnore(node, goleakName); ok {
			b.entries.add(key(familyGoleak, name, ignore))
		}
		return true
	})
}

func goleakIgnore(node ast.Node, goleakName string) (string, bool) {
	selector, isSelector := calledSelector(node)
	if !isSelector {
		return "", false
	}
	receiver, isIdent := selector.X.(*ast.Ident)
	if !isIdent || receiver.Name != goleakName || !strings.HasPrefix(selector.Sel.Name, ignorePrefix) {
		return "", false
	}
	return selector.Sel.Name, true
}

func calledSelector(node ast.Node) (*ast.SelectorExpr, bool) {
	call, isCall := node.(*ast.CallExpr)
	if !isCall {
		return nil, false
	}
	selector, isSelector := call.Fun.(*ast.SelectorExpr)
	return selector, isSelector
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
	match := nolint.FindStringSubmatch(strings.TrimLeft(comment, commentTrim))
	if match == nil {
		return nil
	}
	if strings.TrimSpace(match[firstSubmatch]) == "" {
		return []string{nolintAll}
	}
	var linters []string
	for linter := range strings.SplitSeq(match[firstSubmatch], listSeparator) {
		linters = append(linters, strings.TrimSpace(linter))
	}
	return linters
}

func (b *builder) addPlacement(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(content), lineBreak) {
		if err := b.addPlacementLine(strings.Fields(line)); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) addPlacementLine(fields []string) error {
	if allowfile.Blank(fields) {
		return nil
	}
	if strings.HasPrefix(fields[0], concernMark) {
		b.addConcernRow(fields)
		return nil
	}
	return b.addRow(fields)
}

func (b *builder) addConcernRow(fields []string) {
	for _, field := range fields[concernsAtRow:] {
		name, value, _ := strings.Cut(field, valueMark)
		b.entries[key(familyMap, placementPath, fields[0], name)] = value
	}
}

func (b *builder) addRow(fields []string) error {
	dir := fields[0]
	for _, field := range fields[concernsAtRow:] {
		name, value, _ := strings.Cut(field, valueMark)
		if err := b.addRowField(dir, name, value); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) addRowField(dir, name, value string) error {
	switch name {
	case fieldLayer:
		b.entries[key(familyMap, placementPath, dir, fieldLayer)] = value
	case fieldConcerns:
		b.addConcerns(dir, value)
	case fieldMax:
		return b.addMax(dir, value)
	}
	return nil
}

func (b *builder) addConcerns(dir, value string) {
	for concern := range strings.SplitSeq(value, listSeparator) {
		b.entries[key(familyMap, placementPath, dir, fieldConcern, concern)] = singleEntry
	}
}

func (b *builder) addMax(dir, value string) error {
	if _, err := strconv.Atoi(value); err != nil {
		return fmt.Errorf("%s %s: %w", placementPath, dir, err)
	}
	b.entries[key(familyMap, placementPath, dir, fieldMax)] = value
	return nil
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
