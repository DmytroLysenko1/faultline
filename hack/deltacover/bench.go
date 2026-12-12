package main

import (
	"fmt"
	"go/ast"
	"go/types"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	testingPackage = "testing"
	benchType      = "B"
	benchGone      = "deltacover benchmark not declared in a test file of the measured package: "
	timerRefused   = "deltacover %s:%d uses %s.%s.%s; a measured benchmark may only use for b.Loop()"
)

type testFunc struct {
	decl *ast.FuncDecl
	file *ast.File
	pkg  *load.Package
}

type benchScan struct {
	root  string
	funcs map[*types.Func]testFunc
}

func timerControls() symbols.Set {
	return symbols.Set{
		{
			Package: testingPackage,
			Owner:   benchType,
			Name:    "N",
		},
		{
			Package: testingPackage,
			Owner:   benchType,
			Name:    "ResetTimer",
		},
		{
			Package: testingPackage,
			Owner:   benchType,
			Name:    "StopTimer",
		},
		{
			Package: testingPackage,
			Owner:   benchType,
			Name:    "StartTimer",
		},
	}
}

func benchFindings(measured measurement, benchmark string) []string {
	scan := benchScan{
		root:  measured.root,
		funcs: testFuncs(measured.packages),
	}
	start, found := scan.named(benchmark)
	if !found {
		return []string{benchGone + benchmark}
	}
	lines := scan.refused(scan.funcs[start].pkg, scan.funcs[start].file)
	for _, reached := range scan.reach(start) {
		lines = append(lines, scan.refused(reached.pkg, reached.decl)...)
	}
	return lines
}

func testFuncs(packages []load.Package) map[*types.Func]testFunc {
	found := map[*types.Func]testFunc{}
	for index := range packages {
		addPackageFuncs(found, &packages[index])
	}
	return found
}

func addPackageFuncs(found map[*types.Func]testFunc, pkg *load.Package) {
	for index, file := range pkg.Files {
		if repopath.TestFile(pkg.Names[index]) {
			addTestFuncs(found, pkg, file)
		}
	}
}

func addTestFuncs(found map[*types.Func]testFunc, pkg *load.Package, file *ast.File) {
	for _, function := range funcDecls(file) {
		if object, isFunc := pkg.Info.Defs[function.Name].(*types.Func); isFunc {
			found[object.Origin()] = testFunc{
				decl: function,
				file: file,
				pkg:  pkg,
			}
		}
	}
}

func (s benchScan) named(benchmark string) (*types.Func, bool) {
	for object, each := range s.funcs {
		if each.decl.Recv == nil && each.decl.Name.Name == benchmark {
			return object, true
		}
	}
	return nil, false
}

func (s benchScan) reach(start *types.Func) []testFunc {
	seen := map[*types.Func]bool{
		start: true,
	}
	queue := []*types.Func{start}
	var reached []testFunc
	for len(queue) > 0 {
		current := s.funcs[queue[0]]
		queue = queue[1:]
		reached = append(reached, current)
		queue = enqueue(seen, queue, s.callees(current))
	}
	return reached
}

func enqueue(seen map[*types.Func]bool, queue, callees []*types.Func) []*types.Func {
	for _, callee := range callees {
		if !seen[callee] {
			seen[callee] = true
			queue = append(queue, callee)
		}
	}
	return queue
}

func (s benchScan) callees(caller testFunc) []*types.Func {
	var found []*types.Func
	ast.Inspect(caller.decl.Body, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if !ok {
			return true
		}
		function, isFunc := symbols.FuncOf(caller.pkg.Info, identifier)
		if _, local := s.funcs[function]; isFunc && local {
			found = append(found, function)
		}
		return true
	})
	return found
}

func (s benchScan) refused(pkg *load.Package, node ast.Node) []string {
	var lines []string
	ast.Inspect(node, func(child ast.Node) bool {
		selector, ok := child.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		symbol, resolved := selected(pkg.Info, selector)
		if resolved && timerControls().Has(symbol) {
			position := pkg.Fset.Position(selector.Sel.Pos())
			file := load.Relative(s.root, position.Filename)
			lines = append(lines, fmt.Sprintf(timerRefused, file, position.Line, symbol.Package, symbol.Owner, symbol.Name))
		}
		return true
	})
	return lines
}

func selected(info *types.Info, selector *ast.SelectorExpr) (symbols.Symbol, bool) {
	selection, ok := info.Selections[selector]
	if !ok || selection.Obj().Pkg() == nil {
		return symbols.Symbol{}, false
	}
	owner, found := declaringType(selection)
	return symbols.Symbol{
		Package: selection.Obj().Pkg().Path(),
		Owner:   owner,
		Name:    selection.Obj().Name(),
	}, found
}

func declaringType(selection *types.Selection) (string, bool) {
	current := selection.Recv()
	path := selection.Index()
	for _, step := range path[:len(path)-1] {
		structure, ok := pointee(current).Underlying().(*types.Struct)
		if !ok {
			return "", false
		}
		current = structure.Field(step).Type()
	}
	named, ok := pointee(current).(*types.Named)
	if !ok {
		return "", false
	}
	return named.Obj().Name(), true
}

func pointee(typ types.Type) types.Type {
	unaliased := types.Unalias(typ)
	if pointer, ok := unaliased.(*types.Pointer); ok {
		return types.Unalias(pointer.Elem())
	}
	return unaliased
}
