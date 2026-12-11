package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

const (
	goModPath = "go.mod"
	recursive = "/..."
)

type guardTools struct {
	files    map[string]bool
	packages map[string]bool
}

type packageFiles map[string][]string

func (g guardTools) covers(name string) bool {
	if g.files[name] {
		return true
	}
	return g.packages[path.Dir(name)] && productionGo(name)
}

func productionGo(name string) bool {
	return strings.HasSuffix(name, goSuffix) && !strings.HasSuffix(name, testSuffix)
}

func packagesOf(files []string) packageFiles {
	packages := packageFiles{}
	for _, name := range files {
		if productionGo(name) && !inTestdata(name) {
			packages[path.Dir(name)] = append(packages[path.Dir(name)], name)
		}
	}
	return packages
}

func (b *builder) guarded(tokens, files []string) (guardTools, error) {
	tools := guardTools{
		files:    map[string]bool{},
		packages: map[string]bool{},
	}
	packages := packagesOf(files)
	roots := make([]string, 0, len(tokens))
	for _, each := range tokens {
		roots = append(roots, packages.roots(each)...)
		if _, isPackage := packages[each]; !isPackage && !strings.HasSuffix(each, recursive) {
			tools.files[each] = true
		}
	}
	module, err := b.module()
	if err != nil {
		return guardTools{}, err
	}
	return tools, b.closeOver(tools, packages, module, roots)
}

func (p packageFiles) roots(tokenText string) []string {
	prefix, all := strings.CutSuffix(tokenText, recursive)
	if all {
		return p.under(prefix)
	}
	if _, ok := p[tokenText]; ok {
		return []string{tokenText}
	}
	return nil
}

func (p packageFiles) under(prefix string) []string {
	roots := slices.Sorted(maps.Keys(p))
	return slices.DeleteFunc(roots, func(dir string) bool {
		return dir != prefix && !strings.HasPrefix(dir, prefix+pathSeparator)
	})
}

func (b *builder) module() (string, error) {
	content, found, err := b.tree.read(goModPath)
	if err != nil || !found {
		return "", err
	}
	return load.ModulePath(content)
}

func (b *builder) closeOver(tools guardTools, packages packageFiles, module string, pending []string) error {
	for len(pending) > 0 {
		dir := pending[0]
		pending = pending[1:]
		if tools.packages[dir] {
			continue
		}
		tools.packages[dir] = true
		imported, err := b.imports(packages[dir], module)
		if err != nil {
			return err
		}
		pending = append(pending, imported...)
	}
	return nil
}

func (b *builder) imports(files []string, module string) ([]string, error) {
	var dirs []string
	fset := token.NewFileSet()
	for _, name := range files {
		imported, err := b.fileImports(fset, name, module)
		if err != nil {
			return nil, err
		}
		dirs = append(dirs, imported...)
	}
	return dirs, nil
}

func (b *builder) fileImports(fset *token.FileSet, name, module string) ([]string, error) {
	content, err := b.read(name)
	if err != nil {
		return nil, err
	}
	file, err := parser.ParseFile(fset, name, content, parser.ImportsOnly)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	var dirs []string
	for _, spec := range file.Imports {
		dirs = append(dirs, hackDir(spec.Path.Value, module)...)
	}
	return dirs, nil
}

func hackDir(quoted, module string) []string {
	imported, err := strconv.Unquote(quoted)
	if err != nil {
		return nil
	}
	relative, inModule := strings.CutPrefix(imported, module+pathSeparator)
	if !inModule || !strings.HasPrefix(relative, hackPrefix) {
		return nil
	}
	return []string{path.Clean(relative)}
}
