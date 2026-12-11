package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

const (
	goSuffix   = ".go"
	testSuffix = "_test.go"
)

type mutant struct {
	file   string
	line   int
	offset int
	from   token.Token
	to     token.Token
}

func (m mutant) key() string {
	return fmt.Sprintf("%s:%d %s/%s", m.file, m.line, m.from, m.to)
}

func (m mutant) apply(content []byte) []byte {
	mutated := append([]byte{}, content[:m.offset]...)
	mutated = append(mutated, m.to.String()...)
	return append(mutated, content[m.offset+len(m.from.String()):]...)
}

func swaps() map[token.Token]token.Token {
	return map[token.Token]token.Token{
		token.EQL:  token.NEQ,
		token.NEQ:  token.EQL,
		token.LSS:  token.GEQ,
		token.GEQ:  token.LSS,
		token.GTR:  token.LEQ,
		token.LEQ:  token.GTR,
		token.LAND: token.LOR,
		token.LOR:  token.LAND,
	}
}

func mutantsOf(dir string) ([]mutant, error) {
	entries, err := os.ReadDir(filepath.Clean(dir))
	if err != nil {
		return nil, fmt.Errorf("read package dir: %w", err)
	}
	var found []mutant
	for _, path := range mutableFiles(dir, entries) {
		fileMutants, err := mutantsInFile(path)
		if err != nil {
			return nil, err
		}
		found = append(found, fileMutants...)
	}
	return found, nil
}

func mutableFiles(dir string, entries []os.DirEntry) []string {
	var paths []string
	for _, entry := range entries {
		if mutable(entry) {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	return paths
}

func mutable(entry os.DirEntry) bool {
	name := entry.Name()
	return !entry.IsDir() && strings.HasSuffix(name, goSuffix) && !strings.HasSuffix(name, testSuffix)
}

func mutantsInFile(path string) ([]mutant, error) {
	files := token.NewFileSet()
	parsed, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution|parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if load.Generated(path, parsed) {
		return nil, nil
	}
	var found []mutant
	ast.Inspect(parsed, func(node ast.Node) bool {
		if each, ok := mutantAt(files, path, node); ok {
			found = append(found, each)
		}
		return true
	})
	return found, nil
}

func mutantAt(files *token.FileSet, path string, node ast.Node) (mutant, bool) {
	binary, ok := node.(*ast.BinaryExpr)
	if !ok {
		return mutant{}, false
	}
	to, swapped := swaps()[binary.Op]
	position := files.Position(binary.OpPos)
	return mutant{
		file:   path,
		line:   position.Line,
		offset: position.Offset,
		from:   binary.Op,
		to:     to,
	}, swapped
}
