package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strings"
)

const (
	notFoundWord = "notfound"
	nilName      = "nil"
)

func (u *unit) notFound() []finding {
	var found []finding
	ast.Inspect(u.decl.Body, func(node ast.Node) bool {
		statement, ok := node.(*ast.IfStmt)
		if ok && u.mapsEveryErrorToNotFound(statement) {
			found = append(found, u.finding(ruleNotFound))
		}
		return true
	})
	return found
}

func (u *unit) mapsEveryErrorToNotFound(statement *ast.IfStmt) bool {
	checked, ok := u.nonNilError(statement.Cond)
	if !ok || !u.fromCall(checked) {
		return false
	}
	return u.returnsNotFound(statement.Body, checked)
}

func (u *unit) nonNilError(condition ast.Expr) (ast.Expr, bool) {
	comparison, ok := ast.Unparen(condition).(*ast.BinaryExpr)
	if !ok || comparison.Op != token.NEQ {
		return nil, false
	}
	checked, ok := u.comparedWithNil(comparison)
	return checked, ok && isError(u.info.TypeOf(checked))
}

func (u *unit) comparedWithNil(comparison *ast.BinaryExpr) (ast.Expr, bool) {
	if u.isNil(comparison.Y) {
		return comparison.X, true
	}
	return comparison.Y, u.isNil(comparison.X)
}

func (u *unit) isNil(value ast.Expr) bool {
	identifier, ok := ast.Unparen(value).(*ast.Ident)
	if !ok || identifier.Name != nilName {
		return false
	}
	_, isNilObject := u.info.Uses[identifier].(*types.Nil)
	return isNilObject
}

func (u *unit) fromCall(checked ast.Expr) bool {
	value := ast.Unparen(checked)
	if identifier, ok := value.(*ast.Ident); ok {
		value = ast.Unparen(u.sourceOf(identifier))
	}
	_, ok := value.(*ast.CallExpr)
	return ok
}

func (u *unit) returnsNotFound(body *ast.BlockStmt, checked ast.Expr) bool {
	found := false
	ast.Inspect(body, func(node ast.Node) bool {
		if u.discriminates(node, checked) {
			return false
		}
		statement, ok := node.(*ast.ReturnStmt)
		found = found || ok && u.carriesNotFound(statement)
		return !found
	})
	return found
}

func (u *unit) discriminates(node ast.Node, checked ast.Expr) bool {
	switch typed := node.(type) {
	case *ast.FuncLit:
		return true
	case *ast.IfStmt:
		return u.refersTo(typed.Cond, checked)
	case *ast.CaseClause:
		return slices.ContainsFunc(typed.List, func(value ast.Expr) bool {
			return u.refersTo(value, checked)
		})
	}
	return false
}

func (u *unit) refersTo(node ast.Node, checked ast.Expr) bool {
	object := u.objectOf(checked)
	if object != nil {
		return u.mentions(node, object)
	}
	text := types.ExprString(checked)
	found := false
	ast.Inspect(node, func(child ast.Node) bool {
		value, ok := child.(ast.Expr)
		found = found || ok && types.ExprString(value) == text
		return !found
	})
	return found
}

func (u *unit) carriesNotFound(statement *ast.ReturnStmt) bool {
	found := false
	for _, result := range statement.Results {
		ast.Inspect(result, func(node ast.Node) bool {
			value, ok := node.(ast.Expr)
			found = found || ok && u.namesNotFound(value)
			return !found
		})
	}
	return found
}

func (u *unit) namesNotFound(value ast.Expr) bool {
	carried, ok := u.sentinelOf(value)
	if !ok {
		carried, ok = concreteError(u.info.TypeOf(value))
	}
	return ok && strings.Contains(strings.ToLower(carried.name), notFoundWord)
}
