package main

import (
	"go/parser"
	"go/token"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/google/go-cmp/cmp"
)

const (
	nolintCorpus   = "testdata/nolint/corpus.go"
	golangciOutput = "testdata/nolint/golangci.golden"
	corpusLinter   = "lll"
)

func reportedLines(t *testing.T) []int {
	t.Helper()
	content, err := os.ReadFile(golangciOutput)
	if err != nil {
		t.Fatalf("read %s: %v", golangciOutput, err)
	}
	var lines []int
	for _, match := range regexp.MustCompile(`(?m)^corpus\.go:(\d+):`).FindAllStringSubmatch(string(content), allMatches) {
		line, err := strconv.Atoi(match[1])
		if err != nil {
			t.Fatalf("line %q: %v", match[1], err)
		}
		lines = append(lines, line)
	}
	return lines
}

func unsuppressedLines(t *testing.T) []int {
	t.Helper()
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, nolintCorpus, nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse %s: %v", nolintCorpus, err)
	}
	nolint := nolintLine()
	suppressed := map[int][]string{}
	for _, group := range file.Comments {
		for _, comment := range group.List {
			line := files.Position(comment.Pos()).Line
			suppressed[line] = append(suppressed[line], nolintLinters(nolint, comment.Text)...)
		}
	}
	var lines []int
	for _, line := range slices.Sorted(maps.Keys(suppressed)) {
		linters := suppressed[line]
		if !slices.Contains(linters, corpusLinter) && !slices.Contains(linters, nolintAll) {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestNolintCountsWhatGolangciSuppresses(t *testing.T) {
	want := reportedLines(t)
	if len(want) == 0 {
		t.Fatalf("%s reports no line: the corpus proves nothing", golangciOutput)
	}
	if diff := cmp.Diff(want, unsuppressedLines(t)); diff != "" {
		t.Errorf("lines golangci reports vs lines the nolint count leaves unsuppressed, "+
			"regenerate the golden with make nolint-golden (-want +got):\n%s", diff)
	}
}
