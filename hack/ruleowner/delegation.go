package main

import (
	"go/ast"
	"go/types"
	"regexp"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/hack/internal/wrapf"
)

const (
	constructorPrefix = "new"
	unwrapName        = "Unwrap"
)

type delegation map[*ast.Ident]bool

type delegator struct {
	pkg       *load.Package
	composite *regexp.Regexp
}

type verdictFlow struct {
	delegator
	owned    map[types.Object]bool
	returned map[ast.Expr]bool
	carriers map[*ast.CallExpr]types.Object
}

func (d delegator) rules(file *ast.File) delegation {
	delegated := delegation{}
	for _, decl := range file.Decls {
		function, ok := decl.(*ast.FuncDecl)
		if ok && function.Body != nil && d.compositeValidator(function) {
			d.mark(function, delegated)
		}
	}
	return delegated
}

func (d delegator) compositeValidator(function *ast.FuncDecl) bool {
	if !d.composite.MatchString(function.Name.Name) {
		return false
	}
	object, ok := d.pkg.Info.Defs[function.Name].(*types.Func)
	if !ok {
		return false
	}
	signature := object.Signature()
	if signature.Recv() != nil {
		return d.declaredHere(signature.Recv().Type())
	}
	return d.constructsOwn(function.Name.Name, signature)
}

func (d delegator) constructsOwn(name string, signature *types.Signature) bool {
	if !strings.HasPrefix(strings.ToLower(name), constructorPrefix) || signature.Results().Len() == 0 {
		return false
	}
	return d.declaredHere(signature.Results().At(0).Type())
}

func (d delegator) declaredHere(typ types.Type) bool {
	if pointer, ok := typ.(*types.Pointer); ok {
		typ = pointer.Elem()
	}
	named, ok := typ.(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == d.pkg.Path
}

func (d delegator) mark(function *ast.FuncDecl, delegated delegation) {
	flow := verdictFlow{
		delegator: d,
		owned:     d.ownedObjects(function),
		returned:  d.returnedVerdicts(function.Body),
		carriers:  d.verdictCarriers(function.Body),
	}
	ast.Inspect(function.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			if rule := flow.delegatedRule(call); rule != nil {
				delegated[rule] = true
			}
		}
		return true
	})
}

func (f verdictFlow) delegatedRule(call *ast.CallExpr) *ast.Ident {
	rule, subject := f.ruleAndSubject(call)
	if rule == nil || subject == nil {
		return nil
	}
	if !f.ownedSubject(subject) || !f.verdictReturned(call) {
		return nil
	}
	return rule
}

func (f verdictFlow) ownedSubject(subject ast.Expr) bool {
	root := rootIdent(subject)
	return root != nil && f.owned[f.pkg.Info.Uses[root]]
}

func (d delegator) ownedObjects(function *ast.FuncDecl) map[types.Object]bool {
	owned := map[types.Object]bool{}
	for _, list := range []*ast.FieldList{function.Recv, function.Type.Params} {
		d.own(owned, list)
	}
	return owned
}

func (d delegator) own(owned map[types.Object]bool, list *ast.FieldList) {
	if list == nil {
		return
	}
	for _, field := range list.List {
		for _, identifier := range field.Names {
			owned[d.pkg.Info.Defs[identifier]] = true
		}
	}
}

func (f verdictFlow) verdictReturned(call *ast.CallExpr) bool {
	if f.returned[call] {
		return true
	}
	carrier, ok := f.carriers[call]
	return ok && f.carrierReturned(carrier)
}

func (f verdictFlow) carrierReturned(carrier types.Object) bool {
	for expression := range f.returned {
		identifier, isIdent := expression.(*ast.Ident)
		if isIdent && f.pkg.Info.Uses[identifier] == carrier {
			return true
		}
	}
	return false
}

func (d delegator) verdictCarriers(body *ast.BlockStmt) map[*ast.CallExpr]types.Object {
	carriers := map[*ast.CallExpr]types.Object{}
	ast.Inspect(body, func(node ast.Node) bool {
		if call, object, ok := d.carrierAssign(node); ok {
			d.carry(call, object, carriers)
		}
		return true
	})
	return carriers
}

func (d delegator) carrierAssign(node ast.Node) (*ast.CallExpr, types.Object, bool) {
	assign, ok := node.(*ast.AssignStmt)
	if !ok || len(assign.Rhs) != 1 {
		return nil, nil, false
	}
	call, ok := assign.Rhs[0].(*ast.CallExpr)
	if !ok {
		return nil, nil, false
	}
	verdict, ok := assign.Lhs[len(assign.Lhs)-1].(*ast.Ident)
	if !ok {
		return nil, nil, false
	}
	object := d.pkg.Info.ObjectOf(verdict)
	return call, object, object != nil
}

func (d delegator) carry(call *ast.CallExpr, object types.Object, carriers map[*ast.CallExpr]types.Object) {
	carriers[call] = object
	for _, argument := range d.carriedArguments(call) {
		if inner, ok := ast.Unparen(argument).(*ast.CallExpr); ok {
			d.carry(inner, object, carriers)
		}
	}
}

func (d delegator) returnedVerdicts(body *ast.BlockStmt) map[ast.Expr]bool {
	returned := map[ast.Expr]bool{}
	ast.Inspect(body, func(node ast.Node) bool {
		if statement, ok := node.(*ast.ReturnStmt); ok {
			for _, result := range statement.Results {
				d.collectVerdicts(result, returned)
			}
		}
		return true
	})
	return returned
}

func (d delegator) collectVerdicts(expression ast.Expr, returned map[ast.Expr]bool) {
	expression = ast.Unparen(expression)
	returned[expression] = true
	for _, inner := range d.carried(expression) {
		d.collectVerdicts(inner, returned)
	}
}

func (d delegator) carried(expression ast.Expr) []ast.Expr {
	switch current := expression.(type) {
	case *ast.CallExpr:
		return d.carriedArguments(current)
	case *ast.UnaryExpr:
		return []ast.Expr{current.X}
	case *ast.CompositeLit:
		return d.wrappedFields(current)
	}
	return nil
}

func (d delegator) carriedArguments(call *ast.CallExpr) []ast.Expr {
	function := d.packageFunction(call)
	if function == nil {
		return nil
	}
	symbol := symbols.SymbolOf(function)
	if symbols.ErrorWrap().Has(symbol) {
		return wrapf.Wrapped(d.pkg.Info, call)
	}
	if symbols.ErrorJoin().Has(symbol) || symbols.ChoiceCalls().Has(symbol) {
		return call.Args
	}
	return nil
}

func (d delegator) packageFunction(call *ast.CallExpr) *types.Func {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	function, ok := d.pkg.Info.Uses[selector.Sel].(*types.Func)
	if !ok || function.Pkg() == nil {
		return nil
	}
	return function
}

func (d delegator) wrappedFields(literal *ast.CompositeLit) []ast.Expr {
	typ := d.pkg.Info.TypeOf(literal)
	if typ == nil || !unwraps(typ) {
		return nil
	}
	var fields []ast.Expr
	for _, element := range literal.Elts {
		if pair, ok := element.(*ast.KeyValueExpr); ok {
			fields = append(fields, pair.Value)
		}
	}
	return fields
}

func unwraps(typ types.Type) bool {
	methods := types.NewMethodSet(types.NewPointer(typ))
	return methods.Lookup(nil, unwrapName) != nil
}

func (d delegator) ruleAndSubject(call *ast.CallExpr) (*ast.Ident, ast.Expr) {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil, nil
	}
	selection, isMethod := d.pkg.Info.Selections[selector]
	if isMethod && selection.Kind() == types.MethodVal {
		return selector.Sel, selector.X
	}
	if len(call.Args) == 0 {
		return nil, nil
	}
	return selector.Sel, call.Args[0]
}

func rootIdent(expression ast.Expr) *ast.Ident {
	for expression != nil {
		expression = ast.Unparen(expression)
		if identifier, ok := expression.(*ast.Ident); ok {
			return identifier
		}
		expression = inner(expression)
	}
	return nil
}

func inner(expression ast.Expr) ast.Expr {
	switch current := expression.(type) {
	case *ast.SelectorExpr:
		return current.X
	case *ast.CallExpr:
		return current.Fun
	case *ast.StarExpr:
		return current.X
	case *ast.IndexExpr:
		return current.X
	}
	return nil
}
