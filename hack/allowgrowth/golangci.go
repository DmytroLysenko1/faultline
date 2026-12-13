package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	listMark  = "[]"
	pathJoint = "."
)

func (b *builder) addGolangci(name string) error {
	content, err := b.read(name)
	if err != nil {
		return err
	}
	var config any
	if err := yaml.Unmarshal(content, &config); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	var rules golangciRules
	if err := yaml.Unmarshal(content, &rules); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	b.addDepguard(rules.Linters.Settings.Depguard.Rules)
	return b.flatten("", config)
}

func textFields() []string {
	return []string{"msg", "desc", "text"}
}

func (b *builder) flatten(path string, node any) error {
	if path == depguardPath {
		return nil
	}
	switch typed := node.(type) {
	case map[string]any:
		return b.flattenMap(path, typed)
	case []any:
		return b.flattenList(path, typed)
	}
	b.entries[key(familyGolangci, golangciPath, path)] = escape(fmt.Sprint(node))
	return nil
}

func (b *builder) flattenMap(path string, node map[string]any) error {
	for _, name := range slices.Sorted(maps.Keys(node)) {
		if err := b.flatten(strings.TrimPrefix(path+pathJoint+name, pathJoint), node[name]); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) flattenList(path string, node []any) error {
	for _, element := range node {
		text, err := elementText(element)
		if err != nil {
			return err
		}
		b.entries.add(key(familyGolangci, golangciPath, path+listMark, text))
	}
	return nil
}

func elementText(element any) (string, error) {
	switch typed := element.(type) {
	case map[string]any:
		return encoded(matchingFields(typed))
	case []any:
		return encoded(typed)
	}
	return fmt.Sprint(element), nil
}

func encoded(element any) (string, error) {
	text, err := json.Marshal(element)
	if err != nil {
		return "", fmt.Errorf("golangci list element: %w", err)
	}
	return string(text), nil
}

func matchingFields(element map[string]any) map[string]any {
	fields := maps.Clone(element)
	maps.DeleteFunc(fields, func(name string, _ any) bool {
		return slices.Contains(textFields(), name)
	})
	return fields
}
