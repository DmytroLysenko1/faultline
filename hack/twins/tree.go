package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	testMainName = "TestMain"
	mainName     = "main"
)

type packageKey struct {
	dir  string
	name string
}

type parsedFile struct {
	path string
	key  packageKey
	file *ast.File
}

func generatedCode(relative string, entry fs.DirEntry) bool {
	return repopath.GeneratedPath(relative)
}

func parseTree(fset *token.FileSet, root string) ([]parsedFile, error) {
	names, err := load.GoFiles(root, true, generatedCode)
	if err != nil {
		return nil, fmt.Errorf("twins list files: %w", err)
	}
	files := make([]parsedFile, 0, len(names))
	for _, relative := range names {
		parsed, err := parseOne(fset, root, relative)
		if err != nil {
			return nil, err
		}
		files = append(files, parsed)
	}
	return slices.DeleteFunc(files, generatedFile), nil
}

func generatedFile(parsed parsedFile) bool {
	return load.Generated(parsed.path, parsed.file)
}

func parseOne(fset *token.FileSet, root, relative string) (parsedFile, error) {
	mode := parser.SkipObjectResolution | parser.ParseComments
	file, err := parser.ParseFile(fset, filepath.Join(root, relative), nil, mode)
	if err != nil {
		return parsedFile{}, fmt.Errorf("twins parse %s: %w", relative, err)
	}
	return parsedFile{
		path: relative,
		key: packageKey{
			dir:  filepath.Dir(relative),
			name: file.Name.Name,
		},
		file: file,
	}, nil
}

func packageNames(files []parsedFile) map[packageKey]map[string]bool {
	own := map[packageKey]map[string]bool{}
	for _, parsed := range files {
		if own[parsed.key] == nil {
			own[parsed.key] = map[string]bool{}
		}
		for _, declaration := range parsed.file.Decls {
			addDeclared(declaration, own[parsed.key])
		}
	}
	return own
}

func addDeclared(declaration ast.Decl, names map[string]bool) {
	switch typed := declaration.(type) {
	case *ast.FuncDecl:
		if typed.Recv == nil {
			names[typed.Name.Name] = true
		}
	case *ast.GenDecl:
		for _, spec := range typed.Specs {
			addSpec(spec, names)
		}
	}
}

func addSpec(spec ast.Spec, names map[string]bool) {
	switch declared := spec.(type) {
	case *ast.TypeSpec:
		names[declared.Name.Name] = true
	case *ast.ValueSpec:
		addSentinels(declared, names)
	}
}

func addSentinels(spec *ast.ValueSpec, names map[string]bool) {
	for index, name := range spec.Names {
		if index < len(spec.Values) && sentinel(spec.Values[index]) {
			names[name.Name] = true
		}
	}
}

func sentinel(value ast.Expr) bool {
	call, ok := value.(*ast.CallExpr)
	if !ok {
		return false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	base, ok := selector.X.(*ast.Ident)
	return ok && errorMaker(base.Name, selector.Sel.Name)
}

func errorMaker(base, name string) bool {
	symbol := symbols.Symbol{
		Package: base,
		Name:    name,
	}
	return symbols.ErrorNew().Has(symbol) || symbols.ErrorWrap().Has(symbol)
}

func units(file *ast.File) []unit {
	found := make([]unit, 0, len(file.Decls))
	for _, declaration := range file.Decls {
		found = append(found, declaredUnits(declaration)...)
	}
	return found
}

func declaredUnits(declaration ast.Decl) []unit {
	switch typed := declaration.(type) {
	case *ast.FuncDecl:
		return funcUnits(typed)
	case *ast.GenDecl:
		return packageFuncLits(typed)
	}
	return nil
}

func funcUnits(declaration *ast.FuncDecl) []unit {
	name := declaration.Name.Name
	if declaration.Body == nil || name == testMainName || name == mainName {
		return nil
	}
	return []unit{{
		name:     name,
		receiver: declaration.Recv,
		kind:     declaration.Type,
		body:     declaration.Body,
		node:     declaration,
	}}
}

func packageFuncLits(declaration *ast.GenDecl) []unit {
	var found []unit
	for _, spec := range declaration.Specs {
		if value, ok := spec.(*ast.ValueSpec); ok {
			found = append(found, literalUnits(value)...)
		}
	}
	return found
}

func literalUnits(value *ast.ValueSpec) []unit {
	var found []unit
	for index, expression := range value.Values {
		literal, isLiteral := expression.(*ast.FuncLit)
		if isLiteral && index < len(value.Names) {
			found = append(found, unit{
				name: value.Names[index].Name,
				kind: literal.Type,
				body: literal.Body,
				node: literal,
			})
		}
	}
	return found
}
