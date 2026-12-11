package main

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
)

const (
	recipePrefix    = "\t"
	helpMark        = "##"
	shellCat        = "shell cat "
	targetVariable  = "$@"
	appendOperator  = "+="
	simpleOperator  = ":="
	posixOperator   = "::="
	ifUnsetOperator = "?="
	maxExpansions   = 8
	targetNameAt    = 1
	targetPrereqAt  = 2
	variableNameAt  = 1
	variableOpAt    = 2
	variableTextAt  = 3
	referenceAt     = 1
)

type target struct {
	prerequisites []string
	recipe        []string
}

type variable struct {
	text   string
	simple bool
}

type undefinedReference bool

const (
	undefinedIsEmpty undefinedReference = true
	undefinedStays   undefinedReference = false
)

type makefile struct {
	variables map[string]variable
	targets   map[string]target
	read      func(name string) ([]byte, error)
	current   []string
	failure   error
}

func targetLine() *regexp.Regexp {
	return regexp.MustCompile(`^([^\s:=#][^:=#]*):(?:[^=]|$)(.*)$`)
}

func variableLine() *regexp.Regexp {
	return regexp.MustCompile(`^([A-Za-z0-9_]+)\s*(::=|:=|\?=|\+=|=)\s*(.*)$`)
}

func conditionalLine() *regexp.Regexp {
	return regexp.MustCompile(`^\s*(ifeq|ifneq|ifdef|ifndef|else|endif)\b`)
}

func reference() *regexp.Regexp {
	return regexp.MustCompile(`\$\((shell cat [^)\s]+|[A-Za-z0-9_]+)\)`)
}

func guardRoots() []string {
	return []string{"verify", "verify-static"}
}

func parseMakefile(content string, read func(name string) ([]byte, error)) (map[string]target, error) {
	parsed := &makefile{
		variables: map[string]variable{},
		targets:   map[string]target{},
		read:      read,
	}
	for line := range strings.SplitSeq(content, lineBreak) {
		parsed.addLine(line)
	}
	targets := parsed.expanded()
	return targets, parsed.failure
}

func (m *makefile) addLine(line string) {
	if conditionalLine().MatchString(line) {
		m.addRecipe(line)
		return
	}
	if strings.HasPrefix(line, recipePrefix) {
		m.addRecipe(line)
		return
	}
	if m.addVariable(variableLine().FindStringSubmatch(line)) {
		m.current = nil
		return
	}
	m.current = m.addTarget(targetLine().FindStringSubmatch(line))
}

func (m *makefile) addRecipe(line string) {
	for _, name := range m.current {
		entry := m.targets[name]
		entry.recipe = append(entry.recipe, strings.TrimSpace(line))
		m.targets[name] = entry
	}
}

func (m *makefile) addVariable(match []string) bool {
	if match == nil {
		return false
	}
	name, text := match[variableNameAt], strings.TrimSpace(match[variableTextAt])
	previous, defined := m.variables[name]
	switch match[variableOpAt] {
	case simpleOperator, posixOperator:
		m.variables[name] = variable{
			text:   m.expand(text, undefinedIsEmpty),
			simple: true,
		}
	case ifUnsetOperator:
		m.variables[name] = cmp.Or(previous, variable{
			text: text,
		})
	case appendOperator:
		m.variables[name] = previous.appended(m, text, defined)
	default:
		m.variables[name] = variable{
			text: text,
		}
	}
	return true
}

func (v variable) appended(m *makefile, text string, defined bool) variable {
	if !defined {
		return variable{
			text: text,
		}
	}
	if v.simple {
		text = m.expand(text, undefinedIsEmpty)
	}
	return variable{
		text:   strings.TrimSpace(v.text + " " + text),
		simple: v.simple,
	}
}

func (m *makefile) addTarget(match []string) []string {
	if match == nil {
		return nil
	}
	prerequisites, _, _ := strings.Cut(match[targetPrereqAt], helpMark)
	names := strings.Fields(m.expand(match[targetNameAt], undefinedIsEmpty))
	for _, name := range names {
		m.targets[name] = target{
			prerequisites: strings.Fields(m.expand(prerequisites, undefinedIsEmpty)),
		}
	}
	return names
}

func (m *makefile) expanded() map[string]target {
	targets := make(map[string]target, len(m.targets))
	for name, entry := range m.targets {
		recipe := make([]string, 0, len(entry.recipe))
		for _, line := range entry.recipe {
			recipe = append(recipe, m.expand(strings.ReplaceAll(line, targetVariable, name), undefinedStays))
		}
		targets[name] = target{
			prerequisites: entry.prerequisites,
			recipe:        recipe,
		}
	}
	return targets
}

func (m *makefile) expand(text string, undefined undefinedReference) string {
	references := reference()
	for range maxExpansions {
		expanded := references.ReplaceAllStringFunc(text, func(token string) string {
			return m.value(token, undefined)
		})
		if expanded == text {
			return text
		}
		text = expanded
	}
	return text
}

func (m *makefile) value(token string, undefined undefinedReference) string {
	name := reference().FindStringSubmatch(token)[referenceAt]
	if file, ok := strings.CutPrefix(name, shellCat); ok {
		content, err := m.read(file)
		m.failure = cmp.Or(m.failure, err)
		return strings.Join(strings.Fields(string(content)), " ")
	}
	value, ok := m.variables[name]
	if ok {
		return value.text
	}
	if undefined == undefinedIsEmpty {
		return ""
	}
	return token
}

func guardClosure(targets map[string]target) []string {
	seen := map[string]bool{}
	pending := guardRoots()
	for len(pending) > 0 {
		name := pending[0]
		pending = pending[1:]
		if _, known := targets[name]; !known || seen[name] {
			continue
		}
		seen[name] = true
		pending = append(pending, targets[name].prerequisites...)
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
