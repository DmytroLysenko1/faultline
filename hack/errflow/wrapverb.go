package main

import (
	"go/ast"
	"maps"
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/hack/internal/wrapf"
)

const textMethod = "Error"

func (ix *flowIndex) lossyWraps(current *unit) []finding {
	checked := ix.checked[current.function]
	if len(checked) == 0 {
		return nil
	}
	var found []finding
	inspectOwn(current.decl.Body, func(node ast.Node) {
		call, ok := node.(*ast.CallExpr)
		if ok && ix.breaksCheck(current, call, checked) {
			found = append(found, current.finding(ruleWrapVerb))
		}
	})
	return found
}

func (ix *flowIndex) breaksCheck(current *unit, call *ast.CallExpr, checked map[target]bool) bool {
	lost := ix.reach(current, current.flattened(call))
	if len(lost) == 0 {
		return false
	}
	kept := ix.reach(current, current.unchanged(call))
	for wanted := range checked {
		if matchesAny(lost, wanted) && !matchesAny(kept, wanted) {
			return true
		}
	}
	return false
}

func (ix *flowIndex) reach(current *unit, operands []ast.Expr) []target {
	var reached []target
	for _, operand := range operands {
		found := current.trace(operand)
		reached = append(reached, found.targets...)
		for _, callee := range found.callees {
			reached = slices.AppendSeq(reached, maps.Keys(ix.carries[callee]))
		}
	}
	return reached
}

func matchesAny(targets []target, wanted target) bool {
	return slices.ContainsFunc(targets, wanted.matches)
}

func (u *unit) flattened(call *ast.CallExpr) []ast.Expr {
	callee, ok := u.calleeOf(call)
	if !ok {
		return nil
	}
	symbol := symbols.SymbolOf(callee)
	if symbols.ErrorWrap().Has(symbol) {
		return u.errorOperands(wrapf.Printed(u.info, call))
	}
	if symbols.ErrorNew().Has(symbol) {
		return u.errorOperands(call.Args)
	}
	return nil
}

func (u *unit) errorOperands(arguments []ast.Expr) []ast.Expr {
	return lo.FlatMap(arguments, func(argument ast.Expr, _ int) []ast.Expr {
		return u.operandsIn(argument)
	})
}

func (u *unit) operandsIn(argument ast.Expr) []ast.Expr {
	var operands []ast.Expr
	ast.Inspect(argument, func(node ast.Node) bool {
		value, ok := node.(ast.Expr)
		if !ok {
			return true
		}
		operand, found := u.errorOperand(value)
		if found {
			operands = append(operands, operand)
		}
		return !found
	})
	return operands
}

func (u *unit) errorOperand(value ast.Expr) (ast.Expr, bool) {
	if receiver, ok := u.errorText(value); ok {
		return receiver, true
	}
	return value, isError(u.info.TypeOf(value))
}

func (u *unit) errorText(value ast.Expr) (ast.Expr, bool) {
	selector, ok := textCall(value)
	if !ok || !isError(u.info.TypeOf(selector.X)) {
		return nil, false
	}
	return selector.X, true
}

func textCall(value ast.Expr) (*ast.SelectorExpr, bool) {
	call, ok := value.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return nil, false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	return selector, ok && selector.Sel.Name == textMethod
}
