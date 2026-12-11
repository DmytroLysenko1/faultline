package main

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
)

const (
	recipePrefix   = "\t"
	helpMark       = "##"
	shellCat       = "shell cat "
	targetVariable = "$@"
	appendOperator = "+="
	maxExpansions  = 8
	targetNameAt   = 1
	targetPrereqAt = 2
	variableNameAt = 1
	variableOpAt   = 2
	variableTextAt = 3
	referenceAt    = 1
)

type target struct {
	prerequisites []string
	recipe        []string
}

type makefile struct {
	variables map[string]string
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
		variables: map[string]string{},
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
	value := strings.TrimSpace(match[variableTextAt])
	if match[variableOpAt] == appendOperator {
		value = strings.TrimSpace(m.variables[match[variableNameAt]] + " " + value)
	}
	m.variables[match[variableNameAt]] = value
	return true
}

func (m *makefile) addTarget(match []string) []string {
	if match == nil {
		return nil
	}
	prerequisites, _, _ := strings.Cut(match[targetPrereqAt], helpMark)
	names := strings.Fields(m.expand(match[targetNameAt]))
	for _, name := range names {
		m.targets[name] = target{
			prerequisites: strings.Fields(prerequisites),
		}
	}
	return names
}

func (m *makefile) expanded() map[string]target {
	targets := make(map[string]target, len(m.targets))
	for name, entry := range m.targets {
		recipe := make([]string, 0, len(entry.recipe))
		for _, line := range entry.recipe {
			recipe = append(recipe, m.expand(strings.ReplaceAll(line, targetVariable, name)))
		}
		targets[name] = target{
			prerequisites: strings.Fields(m.expand(strings.Join(entry.prerequisites, " "))),
			recipe:        recipe,
		}
	}
	return targets
}

func (m *makefile) expand(text string) string {
	references := reference()
	for range maxExpansions {
		expanded := references.ReplaceAllStringFunc(text, m.value)
		if expanded == text {
			return text
		}
		text = expanded
	}
	return text
}

func (m *makefile) value(token string) string {
	name := reference().FindStringSubmatch(token)[referenceAt]
	if file, ok := strings.CutPrefix(name, shellCat); ok {
		content, err := m.read(file)
		m.failure = cmp.Or(m.failure, err)
		return strings.Join(strings.Fields(string(content)), " ")
	}
	value, ok := m.variables[name]
	if !ok {
		return token
	}
	return value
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
