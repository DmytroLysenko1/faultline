package main

import (
	"go/ast"
	"go/token"
	"go/types"

	"github.com/samber/lo"
	"golang.org/x/tools/go/types/typeutil"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/hack/internal/wrapf"
)

const (
	traceDepth   = 4
	errorType    = "error"
	ownerJoiner  = "."
	checkOperand = 0
	isTarget     = 1
	checkArity   = 2
	isName       = "Is"
	asName       = "As"
)

type assignment struct {
	pos   token.Pos
	value ast.Expr
}

type traced struct {
	targets []target
	callees []*types.Func
}

type unit struct {
	info     *types.Info
	file     string
	name     string
	decl     *ast.FuncDecl
	function *types.Func
	sources  map[types.Object][]assignment
}

func unitsOf(pkg *load.Package) []*unit {
	var units []*unit
	for position, file := range pkg.Files {
		name := pkg.Names[position]
		if !load.Generated(name, file) {
			units = append(units, unitsIn(pkg.Info, name, file)...)
		}
	}
	return units
}

func unitsIn(info *types.Info, name string, file *ast.File) []*unit {
	return lo.FilterMap(file.Decls, func(declaration ast.Decl, _ int) (*unit, bool) {
		return newUnit(info, name, declaration)
	})
}

func newUnit(info *types.Info, file string, declaration ast.Decl) (*unit, bool) {
	decl, ok := declaration.(*ast.FuncDecl)
	if !ok || decl.Body == nil {
		return nil, false
	}
	function, ok := info.Defs[decl.Name].(*types.Func)
	if !ok {
		return nil, false
	}
	return &unit{
		info:     info,
		file:     file,
		name:     displayName(function),
		decl:     decl,
		function: function,
		sources:  assignments(info, decl.Body),
	}, true
}

func displayName(function *types.Func) string {
	symbol := symbols.SymbolOf(function)
	if symbol.Owner == "" {
		return symbol.Name
	}
	return symbol.Owner + ownerJoiner + symbol.Name
}

func (u *unit) finding(rule string) finding {
	return finding{
		rule:     rule,
		file:     u.file,
		function: u.name,
	}
}

func (u *unit) sourceOf(identifier *ast.Ident) ast.Expr {
	var latest assignment
	for _, candidate := range u.sources[u.info.Uses[identifier]] {
		if candidate.pos < identifier.Pos() && candidate.pos > latest.pos {
			latest = candidate
		}
	}
	return latest.value
}

func (u *unit) trace(value ast.Expr) traced {
	var result traced
	u.traceInto(&result, value, 0)
	return result
}

func (u *unit) traceInto(result *traced, value ast.Expr, depth int) {
	if depth > traceDepth {
		return
	}
	value = ast.Unparen(value)
	if found, ok := u.targetOf(value); ok {
		result.targets = append(result.targets, found)
		return
	}
	u.traceExpression(result, value, depth)
}

func (u *unit) traceExpression(result *traced, value ast.Expr, depth int) {
	switch typed := value.(type) {
	case *ast.Ident:
		if source := u.sourceOf(typed); source != nil {
			u.traceInto(result, source, depth+1)
		}
	case *ast.CallExpr:
		u.traceCall(result, typed, depth)
	}
}

func (u *unit) traceCall(result *traced, call *ast.CallExpr, depth int) {
	for _, operand := range u.unchanged(call) {
		u.traceInto(result, operand, depth+1)
	}
	callee, ok := u.calleeOf(call)
	if ok && !symbols.ErrorPlumbing().Has(symbols.SymbolOf(callee)) {
		result.callees = append(result.callees, callee)
	}
}

func (u *unit) unchanged(call *ast.CallExpr) []ast.Expr {
	callee, ok := u.calleeOf(call)
	if !ok {
		return nil
	}
	symbol := symbols.SymbolOf(callee)
	if symbols.ErrorWrap().Has(symbol) {
		return wrapf.Wrapped(u.info, call)
	}
	if symbols.ErrorJoin().Has(symbol) {
		return call.Args
	}
	return nil
}

func (u *unit) calleeOf(call *ast.CallExpr) (*types.Func, bool) {
	function, ok := typeutil.Callee(u.info, call).(*types.Func)
	if !ok || function.Pkg() == nil {
		return nil, false
	}
	return function.Origin(), true
}

func (u *unit) check(call *ast.CallExpr) (target, ast.Expr, bool) {
	callee, ok := u.calleeOf(call)
	if !ok || len(call.Args) == 0 {
		return target{}, nil, false
	}
	symbol := symbols.SymbolOf(callee)
	if !symbols.Classification().Has(symbol) {
		return target{}, nil, false
	}
	wanted, ok := u.checkedTarget(symbol.Name, call)
	return wanted, call.Args[checkOperand], ok
}

func (u *unit) checkedTarget(name string, call *ast.CallExpr) (target, bool) {
	switch name {
	case isName:
		return u.sentinelTarget(call)
	case asName:
		return u.pointeeTarget(call)
	}
	return concreteError(firstResult(u.info.TypeOf(call)))
}

func (u *unit) sentinelTarget(call *ast.CallExpr) (target, bool) {
	if len(call.Args) != checkArity {
		return target{}, false
	}
	return u.targetOf(ast.Unparen(call.Args[isTarget]))
}

func (u *unit) pointeeTarget(call *ast.CallExpr) (target, bool) {
	if len(call.Args) != checkArity {
		return target{}, false
	}
	pointer, ok := u.info.TypeOf(call.Args[isTarget]).(*types.Pointer)
	if !ok {
		return target{}, false
	}
	return concreteError(pointer.Elem())
}

func (u *unit) targetOf(value ast.Expr) (target, bool) {
	if sentinel, ok := u.sentinelOf(value); ok {
		return sentinel, true
	}
	return concreteError(u.info.TypeOf(value))
}

func (u *unit) sentinelOf(value ast.Expr) (target, bool) {
	variable, ok := u.objectOf(value).(*types.Var)
	if !ok || !packageLevel(variable) || !isError(variable.Type()) {
		return target{}, false
	}
	return target{
		pkg:  variable.Pkg().Path(),
		name: variable.Name(),
	}, true
}

func (u *unit) objectOf(value ast.Expr) types.Object {
	switch typed := ast.Unparen(value).(type) {
	case *ast.Ident:
		return u.info.Uses[typed]
	case *ast.SelectorExpr:
		return u.info.Uses[typed.Sel]
	}
	return nil
}

func (u *unit) mentions(node ast.Node, object types.Object) bool {
	found := false
	ast.Inspect(node, func(child ast.Node) bool {
		identifier, ok := child.(*ast.Ident)
		found = found || ok && u.info.Uses[identifier] == object
		return !found
	})
	return found
}
