package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/hack/internal/wrapf"
)

const (
	pathRule  = "path"
	osPackage = "os"
	fsPackage = "io/fs"
	fileOwner = "File"
	rootOwner = "Root"
)

type scope struct {
	info *types.Info
	body *ast.BlockStmt
}

func pathTwice(sources []source, measured map[string]int) {
	for _, src := range sources {
		for _, function := range src.functions() {
			recordPathHits(src, function, measured)
		}
	}
}

func recordPathHits(src source, function *ast.FuncDecl, measured map[string]int) {
	if hits := twicePrinted(scope{
		info: src.pkg.Info,
		body: function.Body,
	}); hits > 0 {
		measured[pathRule+" "+src.owner(function)] = hits
	}
}

func twicePrinted(fn scope) int {
	hits := 0
	ast.Inspect(fn.body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if ok && errorf(fn.info, call) && fn.printsCarriedPath(call) {
			hits++
		}
		return true
	})
	return hits
}

func errorf(info *types.Info, call *ast.CallExpr) bool {
	identifier := expr.NameOf(call.Fun)
	return identifier != nil && symbols.ErrorWrap().Uses(info, identifier)
}

func (fn scope) printsCarriedPath(call *ast.CallExpr) bool {
	carried := fn.wrappedPaths(call)
	return slices.ContainsFunc(wrapf.Printed(fn.info, call), func(printed ast.Expr) bool {
		return mentions(carried, printed)
	})
}

func (fn scope) wrappedPaths(call *ast.CallExpr) []ast.Expr {
	var carried []ast.Expr
	for _, wrapped := range wrapf.Wrapped(fn.info, call) {
		for _, pathCall := range fn.pathCalls(fn.origin(wrapped, call.Pos())) {
			carried = append(carried, fn.carriedPaths(pathCall)...)
		}
	}
	return carried
}

func (fn scope) origin(expression ast.Expr, before token.Pos) ast.Expr {
	identifier, ok := ast.Unparen(expression).(*ast.Ident)
	if !ok {
		return expression
	}
	assign, value := fn.lastAssigned(fn.objectOf(identifier), before)
	if value == nil {
		return nil
	}
	return fn.origin(value, assign.Pos())
}

func (fn scope) objectOf(identifier *ast.Ident) types.Object {
	if object := fn.info.Uses[identifier]; object != nil {
		return object
	}
	return fn.info.Defs[identifier]
}

func (fn scope) lastAssigned(object types.Object, before token.Pos) (*ast.AssignStmt, ast.Expr) {
	var latest *ast.AssignStmt
	var value ast.Expr
	ast.Inspect(fn.body, func(node ast.Node) bool {
		assign, ok := node.(*ast.AssignStmt)
		if !ok || assign.End() > before || object == nil {
			return true
		}
		if assigned := fn.assignedTo(assign, object); assigned != nil {
			latest, value = assign, assigned
		}
		return true
	})
	return latest, value
}

func (fn scope) assignedTo(assign *ast.AssignStmt, object types.Object) ast.Expr {
	index := slices.IndexFunc(assign.Lhs, func(target ast.Expr) bool {
		identifier, ok := target.(*ast.Ident)
		return ok && fn.objectOf(identifier) == object
	})
	if index < 0 {
		return nil
	}
	if len(assign.Rhs) == len(assign.Lhs) {
		return assign.Rhs[index]
	}
	return assign.Rhs[0]
}

func (fn scope) pathCalls(expression ast.Expr) []*ast.CallExpr {
	call, ok := ast.Unparen(expression).(*ast.CallExpr)
	if !ok {
		return nil
	}
	if fn.joins(call) {
		return fn.joinedPathCalls(call)
	}
	if fn.carriesPath(call) {
		return []*ast.CallExpr{call}
	}
	return nil
}

func (fn scope) joins(call *ast.CallExpr) bool {
	identifier := expr.NameOf(call.Fun)
	return identifier != nil && symbols.ErrorJoin().Uses(fn.info, identifier)
}

func (fn scope) joinedPathCalls(call *ast.CallExpr) []*ast.CallExpr {
	joined := make([]*ast.CallExpr, 0, len(call.Args))
	for _, argument := range call.Args {
		joined = append(joined, fn.pathCalls(fn.origin(argument, call.Pos()))...)
	}
	return joined
}

func (fn scope) carriesPath(call *ast.CallExpr) bool {
	identifier := expr.NameOf(call.Fun)
	if identifier == nil {
		return false
	}
	function, ok := symbols.FuncOf(fn.info, identifier)
	if !ok {
		return false
	}
	symbol := symbols.SymbolOf(function)
	return pathMethod(symbol) || pathFunction(symbol) && len(fn.stringArguments(call)) > 0
}

func pathMethod(symbol symbols.Symbol) bool {
	return symbol.Package == osPackage && (symbol.Owner == fileOwner || symbol.Owner == rootOwner)
}

func pathFunction(symbol symbols.Symbol) bool {
	return (symbol.Package == osPackage || symbol.Package == fsPackage) && symbol.Owner == ""
}

func (fn scope) stringArguments(call *ast.CallExpr) []ast.Expr {
	var found []ast.Expr
	for _, argument := range call.Args {
		basic, ok := fn.info.TypeOf(argument).(*types.Basic)
		if ok && basic.Info()&types.IsString != 0 {
			found = append(found, argument)
		}
	}
	return found
}

func (fn scope) carriedPaths(call *ast.CallExpr) []ast.Expr {
	own := fn.stringArguments(call)
	selector, isSelector := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !isSelector || fn.info.Selections[selector] == nil {
		return own
	}
	opener, ok := fn.origin(selector.X, call.Pos()).(*ast.CallExpr)
	if !ok || !fn.carriesPath(opener) {
		return own
	}
	return append(own, fn.carriedPaths(opener)...)
}

func mentions(carried []ast.Expr, printed ast.Expr) bool {
	want := types.ExprString(ast.Unparen(printed))
	found := false
	for _, expression := range carried {
		ast.Inspect(expression, func(node ast.Node) bool {
			child, ok := node.(ast.Expr)
			if ok && types.ExprString(child) == want {
				found = true
			}
			return !found
		})
	}
	return found
}
