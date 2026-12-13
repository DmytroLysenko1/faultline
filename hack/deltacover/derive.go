package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/printer"
	"go/token"
	"go/types"
	"maps"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	valueSeparator = "="
	methodJoin     = "."
)

type target struct {
	name  string
	added bool
}

type declared map[string]*ast.FuncDecl

type comparison struct {
	base      *load.Package
	head      *load.Package
	baseFuncs declared
}

func derive(base, head *load.Package) ([]target, error) {
	compared := comparison{
		base:      base,
		head:      head,
		baseFuncs: functions(base),
	}
	found := compared.varUsers()
	for name, function := range functions(head) {
		if err := compared.classify(found, name, function); err != nil {
			return nil, err
		}
	}
	targets := make([]target, 0, len(found))
	for _, name := range slices.Sorted(maps.Keys(found)) {
		targets = append(targets, target{
			name:  name,
			added: found[name],
		})
	}
	return targets, nil
}

func (c comparison) varUsers() map[string]bool {
	found := map[string]bool{}
	changed := changedVars(c.base, c.head)
	for name, function := range c.baseFuncs {
		if usesAny(c.base, function, changed) {
			found[name] = false
		}
	}
	return found
}

func (c comparison) classify(found map[string]bool, name string, function *ast.FuncDecl) error {
	before, existed := c.baseFuncs[name]
	if !existed {
		found[name] = true
		return nil
	}
	beforeText, err := funcText(c.base.Fset, before)
	if err != nil {
		return err
	}
	afterText, err := funcText(c.head.Fset, function)
	if beforeText != afterText {
		found[name] = false
	}
	return err
}

func funcText(fset *token.FileSet, function *ast.FuncDecl) (string, error) {
	bare := *function
	bare.Doc = nil
	var text bytes.Buffer
	if err := printer.Fprint(&text, fset, &bare); err != nil {
		return "", fmt.Errorf("print %s: %w", funcKey(function), err)
	}
	return text.String(), nil
}

func functions(pkg *load.Package) declared {
	found := declared{}
	for _, file := range pkg.Files {
		for _, function := range funcDecls(file) {
			found[funcKey(function)] = function
		}
	}
	return found
}

func funcDecls(file *ast.File) []*ast.FuncDecl {
	var found []*ast.FuncDecl
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if ok && function.Body != nil {
			found = append(found, function)
		}
	}
	return found
}

func packageVars(pkg *load.Package) map[string]string {
	found := map[string]string{}
	for _, file := range pkg.Files {
		for _, declaration := range file.Decls {
			addVars(found, declaration)
		}
	}
	return found
}

func addVars(found map[string]string, declaration ast.Decl) {
	general, ok := declaration.(*ast.GenDecl)
	if !ok || general.Tok != token.VAR {
		return
	}
	for _, spec := range general.Specs {
		if value, isValue := spec.(*ast.ValueSpec); isValue {
			addSpec(found, value)
		}
	}
}

func addSpec(found map[string]string, value *ast.ValueSpec) {
	for index, name := range value.Names {
		found[name.Name] = valueText(value, index)
	}
}

func valueText(value *ast.ValueSpec, index int) string {
	text := ""
	if value.Type != nil {
		text = types.ExprString(value.Type)
	}
	if index < len(value.Values) {
		text += valueSeparator + types.ExprString(value.Values[index])
	}
	return text
}

func changedVars(base, head *load.Package) map[string]bool {
	after := packageVars(head)
	changed := map[string]bool{}
	for name, text := range packageVars(base) {
		if headText, kept := after[name]; !kept || headText != text {
			changed[name] = true
		}
	}
	return changed
}

func usesAny(pkg *load.Package, function *ast.FuncDecl, changed map[string]bool) bool {
	found := false
	ast.Inspect(function.Body, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if ok && packageVar(pkg, identifier, changed) {
			found = true
		}
		return !found
	})
	return found
}

func packageVar(pkg *load.Package, identifier *ast.Ident, changed map[string]bool) bool {
	variable, ok := pkg.Info.Uses[identifier].(*types.Var)
	if !ok || variable.Pkg() == nil || variable.Pkg().Path() != pkg.Path {
		return false
	}
	return variable.Parent() == variable.Pkg().Scope() && changed[variable.Name()]
}

func funcKey(function *ast.FuncDecl) string {
	receiver, ok := symbols.ReceiverName(function)
	if !ok {
		return function.Name.Name
	}
	return receiver + methodJoin + function.Name.Name
}
