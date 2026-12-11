package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

type sourceLine struct {
	file string
	line int
}

const (
	grepTimeout     = 10 * time.Second
	maxPatternHits  = 10
	grepProgram     = "grep"
	grepFlags       = "-rnE"
	grepPatternFlag = "-f"
	grepStdin       = "-"
	grepRoot        = "."
	lineBreak       = "\n"
	ownersPrefix    = "ssot:"
	findingPrefix   = "finding:"
	answerSeparator = ","
)

func answerSources(answer string) []sourceLine {
	listed, owned := strings.CutPrefix(answer, ownersPrefix)
	if !owned {
		listed, owned = strings.CutPrefix(answer, findingPrefix)
	}
	if !owned {
		return nil
	}
	var sources []sourceLine
	for entry := range strings.SplitSeq(listed, answerSeparator) {
		file, line, _ := strings.Cut(entry, lineMark)
		if number, err := strconv.Atoi(line); err == nil {
			sources = append(sources, sourceLine{
				file: file,
				line: number,
			})
		}
	}
	return sources
}

func (s sourceLine) insideFunction(root string) bool {
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(s.file)), nil, parser.SkipObjectResolution)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(parsed.Decls, func(declaration ast.Decl) bool {
		return s.within(fset, declaration)
	})
}

func (s sourceLine) within(fset *token.FileSet, declaration ast.Decl) bool {
	function, ok := declaration.(*ast.FuncDecl)
	return ok && fset.Position(function.Pos()).Line <= s.line && s.line <= fset.Position(function.End()).Line
}

func patternHits(ctx context.Context, root, pattern string, sources []sourceLine) bool {
	hits, ok := grepHits(ctx, root, pattern)
	return ok && len(sources) > 0 && len(hits) <= maxPatternHits && !slices.ContainsFunc(sources, func(source sourceLine) bool {
		return !source.hitIn(hits)
	})
}

func grepHits(ctx context.Context, root, pattern string) ([]string, bool) {
	ctx, cancel := context.WithTimeout(ctx, grepTimeout)
	defer cancel()
	search := exec.CommandContext(ctx, grepProgram, grepFlags, grepPatternFlag, grepStdin, grepRoot)
	search.Dir = root
	search.Stdin = strings.NewReader(pattern)
	output, err := search.Output()
	if err != nil || ctx.Err() != nil {
		return nil, false
	}
	return strings.Split(strings.TrimSuffix(string(output), lineBreak), lineBreak), true
}

func (s sourceLine) hitIn(hits []string) bool {
	return slices.ContainsFunc(hits, func(hit string) bool {
		return strings.HasPrefix(hit, s.hitPrefix())
	})
}

func (s sourceLine) hitPrefix() string {
	return grepRoot + placementmap.PathSlash + s.file + lineMark + strconv.Itoa(s.line) + lineMark
}
