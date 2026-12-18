package main

import (
	"go/ast"
	"go/types"
	"maps"
	"slices"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
)

type target struct {
	pkg  string
	name string
}

func (t target) matches(other target) bool {
	if t.pkg != other.pkg {
		return false
	}
	return t.name == other.name || t.name == "" || other.name == ""
}

type flowIndex struct {
	units   []*unit
	bodies  map[*types.Func]bool
	carries map[*types.Func]map[target]bool
	passes  map[*types.Func]map[*types.Func]bool
	checked map[*types.Func]map[target]bool
}

func buildIndex(packages []load.Package) *flowIndex {
	index := &flowIndex{
		bodies:  map[*types.Func]bool{},
		carries: map[*types.Func]map[target]bool{},
		passes:  map[*types.Func]map[*types.Func]bool{},
		checked: map[*types.Func]map[target]bool{},
	}
	for position := range packages {
		index.units = append(index.units, unitsOf(&packages[position])...)
	}
	for _, current := range index.units {
		index.bodies[current.function] = true
		index.collectReturns(current)
		index.collectChecks(current)
	}
	index.linkInterfaces(namedTypes(packages))
	index.seedForeign()
	index.settle()
	return index
}

func (ix *flowIndex) collectReturns(current *unit) {
	if !returnsError(current.function) {
		return
	}
	inspectOwn(current.decl.Body, func(node ast.Node) {
		if returned, ok := lastResult(node); ok {
			ix.recordReturn(current.function, current.trace(returned))
		}
	})
}

func lastResult(node ast.Node) (ast.Expr, bool) {
	statement, ok := node.(*ast.ReturnStmt)
	if !ok || len(statement.Results) == 0 {
		return nil, false
	}
	return statement.Results[len(statement.Results)-1], true
}

func (ix *flowIndex) recordReturn(function *types.Func, found traced) {
	for _, carried := range found.targets {
		addTo(ix.carries, function, carried)
	}
	for _, callee := range found.callees {
		addTo(ix.passes, function, callee)
	}
}

func (ix *flowIndex) collectChecks(current *unit) {
	ast.Inspect(current.decl.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			ix.recordCheck(current, call)
		}
		return true
	})
}

func (ix *flowIndex) recordCheck(current *unit, call *ast.CallExpr) {
	wanted, operand, isCheck := current.check(call)
	if !isCheck {
		return
	}
	for _, callee := range current.trace(operand).callees {
		addTo(ix.checked, callee, wanted)
	}
}

func (ix *flowIndex) linkInterfaces(named []*types.Named) {
	for _, candidate := range named {
		contract, ok := candidate.Underlying().(*types.Interface)
		if !ok {
			continue
		}
		for _, concrete := range named {
			ix.linkImplementation(contract, concrete)
		}
	}
}

func (ix *flowIndex) linkImplementation(contract *types.Interface, concrete *types.Named) {
	if types.IsInterface(concrete) || concrete.TypeParams().Len() > 0 {
		return
	}
	pointer := types.NewPointer(concrete)
	if !types.Implements(pointer, contract) {
		return
	}
	for method := range contract.Methods() {
		ix.linkMethod(method, pointer)
	}
}

func (ix *flowIndex) linkMethod(method *types.Func, pointer types.Type) {
	found, _, _ := types.LookupFieldOrMethod(pointer, false, method.Pkg(), method.Name())
	if implementation, isFunc := found.(*types.Func); isFunc {
		addTo(ix.passes, method, implementation.Origin())
	}
}

func (ix *flowIndex) seedForeign() {
	for _, callees := range ix.passes {
		for callee := range callees {
			ix.seedOne(callee)
		}
	}
}

func (ix *flowIndex) seedOne(callee *types.Func) {
	if ix.bodies[callee] || len(ix.passes[callee]) > 0 || callee.Pkg() == nil {
		return
	}
	addTo(ix.carries, callee, target{
		pkg: callee.Pkg().Path(),
	})
}

func (ix *flowIndex) settle() {
	changed := false
	for caller, callees := range ix.passes {
		changed = ix.settleCaller(caller, callees) || changed
	}
	if changed {
		ix.settle()
	}
}

func (ix *flowIndex) settleCaller(caller *types.Func, callees map[*types.Func]bool) bool {
	changed := false
	for callee := range callees {
		changed = copyTargets(ix.carries, callee, caller) || changed
		changed = copyTargets(ix.checked, caller, callee) || changed
	}
	return changed
}

func copyTargets(sets map[*types.Func]map[target]bool, from, to *types.Func) bool {
	changed := false
	for carried := range sets[from] {
		changed = addTo(sets, to, carried) || changed
	}
	return changed
}

func addTo[K, V comparable](sets map[K]map[V]bool, key K, value V) bool {
	if sets[key][value] {
		return false
	}
	if sets[key] == nil {
		sets[key] = map[V]bool{}
	}
	sets[key][value] = true
	return true
}

func namedTypes(packages []load.Package) []*types.Named {
	return lo.FlatMap(packages, func(pkg load.Package, _ int) []*types.Named {
		return lo.FilterMap(slices.Collect(maps.Values(pkg.Info.Defs)), func(object types.Object, _ int) (*types.Named, bool) {
			return packageNamed(object)
		})
	})
}

func packageNamed(object types.Object) (*types.Named, bool) {
	name, ok := object.(*types.TypeName)
	if !ok || name.IsAlias() || name.Pkg() == nil || name.Parent() != name.Pkg().Scope() {
		return nil, false
	}
	named, ok := name.Type().(*types.Named)
	return named, ok
}
