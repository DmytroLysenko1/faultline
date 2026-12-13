package expr

import (
	"go/ast"
	"go/types"
)

func IsBool(info *types.Info, expression ast.Expr) bool {
	typed, ok := info.Types[expression]
	if !ok || typed.Type == nil {
		return false
	}
	basic, isBasic := typed.Type.Underlying().(*types.Basic)
	return isBasic && basic.Info()&types.IsBoolean != 0 && typed.Value == nil
}

func IsError(info *types.Info, expression ast.Expr) bool {
	typed, ok := info.Types[expression]
	return ok && IsErrorType(typed.Type)
}

func NameOf(expression ast.Expr) *ast.Ident {
	switch typed := ast.Unparen(expression).(type) {
	case *ast.Ident:
		return typed
	case *ast.SelectorExpr:
		return typed.Sel
	}
	return nil
}

func ElementValue(element ast.Expr) ast.Expr {
	if pair, keyed := element.(*ast.KeyValueExpr); keyed {
		return pair.Value
	}
	return element
}

func IsErrorType(typ types.Type) bool {
	return typ != nil && types.Identical(typ, types.Universe.Lookup("error").Type())
}
