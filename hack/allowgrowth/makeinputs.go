package main

import (
	"regexp"
	"strings"
)

const (
	makefilePath = "Makefile"
	makeSuffix   = ".mk"
	currentDir   = "./"
	allMatches   = -1
)

type makeInputs map[string]bool

func pathToken() *regexp.Regexp {
	return regexp.MustCompile(`[A-Za-z0-9_./-]+`)
}

func isMakefile(name string) bool {
	return name == makefilePath || strings.HasSuffix(name, makeSuffix)
}

func (b *builder) makeInputs(files []string) (makeInputs, error) {
	tracked := trackedSet(files)
	inputs := makeInputs{}
	for _, name := range files {
		if !isMakefile(name) {
			continue
		}
		content, err := b.read(name)
		if err != nil {
			return nil, err
		}
		inputs[name] = true
		inputs.addNamed(string(content), tracked)
	}
	return inputs, nil
}

func trackedSet(files []string) map[string]bool {
	tracked := map[string]bool{}
	for _, name := range files {
		tracked[name] = true
	}
	return tracked
}

func (m makeInputs) addNamed(content string, tracked map[string]bool) {
	for _, token := range pathToken().FindAllString(content, allMatches) {
		named := strings.TrimPrefix(token, currentDir)
		if tracked[named] {
			m[named] = true
		}
	}
}

func (m makeInputs) covers(name string) bool {
	return m[name]
}
