package main

import (
	"go/ast"
	"go/token"
	"go/types"

	"github.com/samber/lo"
)

func assignments(info *types.Info, body *ast.BlockStmt) map[types.Object][]assignment {
	found := map[types.Object][]assignment{}
	ast.Inspect(body, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.AssignStmt:
			record(info, found, typed.Lhs, typed.Rhs, typed.Pos())
		case *ast.ValueSpec:
			names := lo.Map(typed.Names, func(name *ast.Ident, _ int) ast.Expr {
				return name
			})
			record(info, found, names, typed.Values, typed.Pos())
		}
		return true
	})
	return found
}

func record(info *types.Info, found map[types.Object][]assignment, targets, values []ast.Expr, pos token.Pos) {
	for position, assigned := range targets {
		object := info.ObjectOf(identifierOf(assigned))
		value := valueAt(values, position, len(targets))
		if object == nil || value == nil {
			continue
		}
		found[object] = append(found[object], assignment{
			pos:   pos,
			value: value,
		})
	}
}

func identifierOf(value ast.Expr) *ast.Ident {
	identifier, ok := value.(*ast.Ident)
	if !ok {
		return nil
	}
	return identifier
}

func valueAt(values []ast.Expr, position, count int) ast.Expr {
	if len(values) == count {
		return values[position]
	}
	if len(values) == 1 {
		return values[0]
	}
	return nil
}

func concreteError(value types.Type) (target, bool) {
	if value == nil || types.IsInterface(value) || !isError(value) {
		return target{}, false
	}
	named, ok := namedOf(value)
	if !ok {
		return target{}, false
	}
	owner := named.Obj().Pkg()
	return target{
		pkg:  owner.Path(),
		name: types.TypeString(value, types.RelativeTo(owner)),
	}, true
}

func firstResult(value types.Type) types.Type {
	tuple, ok := value.(*types.Tuple)
	if !ok || tuple.Len() == 0 {
		return nil
	}
	return tuple.At(0).Type()
}

func isError(value types.Type) bool {
	if _, basic := value.(*types.Basic); basic || value == nil {
		return false
	}
	return types.Implements(value, errorInterface())
}

func errorInterface() *types.Interface {
	contract, ok := types.Universe.Lookup(errorType).Type().Underlying().(*types.Interface)
	if !ok {
		return types.NewInterfaceType(nil, nil)
	}
	return contract
}

func returnsError(function *types.Func) bool {
	results := function.Signature().Results()
	if results.Len() == 0 {
		return false
	}
	return types.Identical(results.At(results.Len()-1).Type(), types.Universe.Lookup(errorType).Type())
}

func packageLevel(variable *types.Var) bool {
	return variable.Pkg() != nil && variable.Parent() == variable.Pkg().Scope()
}

func inspectOwn(body ast.Node, visit func(ast.Node)) {
	ast.Inspect(body, func(node ast.Node) bool {
		if _, literal := node.(*ast.FuncLit); literal {
			return false
		}
		if node != nil {
			visit(node)
		}
		return true
	})
}

func namedOf(value types.Type) (*types.Named, bool) {
	if pointer, ok := value.(*types.Pointer); ok {
		value = pointer.Elem()
	}
	named, ok := value.(*types.Named)
	return named, ok && named.Obj().Pkg() != nil
}
