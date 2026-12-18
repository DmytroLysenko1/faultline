package main

import (
	"go/ast"
	"go/types"
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const slogPackage = "log/slog"

func loudLevels() []string {
	return []string{"Error", "ErrorContext", "Warn", "WarnContext"}
}

func (u *unit) loggedAndReturned() []finding {
	if !returnsError(u.function) {
		return nil
	}
	var found []finding
	inspectOwn(u.decl.Body, func(node ast.Node) {
		if u.logsThenReturns(statementsOf(node)) {
			found = append(found, u.finding(ruleLogged))
		}
	})
	return found
}

func statementsOf(node ast.Node) []ast.Stmt {
	switch typed := node.(type) {
	case *ast.BlockStmt:
		return typed.List
	case *ast.CaseClause:
		return typed.Body
	case *ast.CommClause:
		return typed.Body
	}
	return nil
}

func (u *unit) logsThenReturns(statements []ast.Stmt) bool {
	for position, statement := range statements {
		logged := u.loggedErrors(statement)
		if len(logged) > 0 && u.returnsAny(statements[position+1:], logged) {
			return true
		}
	}
	return false
}

func (u *unit) loggedErrors(statement ast.Stmt) []types.Object {
	expression, ok := statement.(*ast.ExprStmt)
	if !ok {
		return nil
	}
	call, ok := expression.X.(*ast.CallExpr)
	if !ok || !u.loudLog(call) {
		return nil
	}
	return lo.FlatMap(call.Args, func(argument ast.Expr, _ int) []types.Object {
		return u.localErrorsIn(argument)
	})
}

func (u *unit) localErrorsIn(argument ast.Expr) []types.Object {
	var logged []types.Object
	ast.Inspect(argument, func(node ast.Node) bool {
		if variable, isLocal := u.localError(node); isLocal {
			logged = append(logged, variable)
		}
		return true
	})
	return logged
}

func (u *unit) loudLog(call *ast.CallExpr) bool {
	callee, ok := u.calleeOf(call)
	if !ok {
		return false
	}
	symbol := symbols.SymbolOf(callee)
	return symbol.Package == slogPackage && slices.Contains(loudLevels(), symbol.Name)
}

func (u *unit) localError(node ast.Node) (*types.Var, bool) {
	identifier, ok := node.(*ast.Ident)
	if !ok {
		return nil, false
	}
	variable, ok := u.info.Uses[identifier].(*types.Var)
	if !ok || packageLevel(variable) || !isError(variable.Type()) {
		return nil, false
	}
	return variable, true
}

func (u *unit) returnsAny(statements []ast.Stmt, logged []types.Object) bool {
	statement, ok := firstReturn(statements)
	if !ok || len(statement.Results) == 0 {
		return false
	}
	last := statement.Results[len(statement.Results)-1]
	return slices.ContainsFunc(logged, func(object types.Object) bool {
		return u.carriesObject(last, object)
	})
}

func (u *unit) carriesObject(value ast.Expr, object types.Object) bool {
	if u.mentions(value, object) {
		return true
	}
	identifier, ok := ast.Unparen(value).(*ast.Ident)
	if !ok {
		return false
	}
	source := u.sourceOf(identifier)
	return source != nil && u.mentions(source, object)
}

func firstReturn(statements []ast.Stmt) (*ast.ReturnStmt, bool) {
	for _, statement := range statements {
		if returned, ok := statement.(*ast.ReturnStmt); ok {
			return returned, true
		}
	}
	return nil, false
}
