package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"path"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

type sourcedUses struct {
	Production []interfaceUse
	All        []interfaceUse
}

type collector struct {
	info    *types.Info
	uses    []interfaceUse
	results []*types.Tuple
}

func usesBySource(packages []load.Package) sourcedUses {
	var uses sourcedUses
	for index := range packages {
		uses.add(&packages[index])
	}
	return uses
}

func (s *sourcedUses) add(pkg *load.Package) {
	for index, file := range pkg.Files {
		found := interfaceUses(pkg.Info, file)
		s.All = append(s.All, found...)
		if !repopath.TestFile(pkg.Names[index]) {
			s.Production = append(s.Production, found...)
		}
	}
}

func (s *sourcedUses) of(pkg *load.Package) []interfaceUse {
	if len(pkg.Names) > 0 && repopath.Harness(path.Dir(pkg.Names[0])) {
		return s.All
	}
	return s.Production
}

func interfaceUses(info *types.Info, file *ast.File) []interfaceUse {
	work := &collector{
		info: info,
	}
	ast.Inspect(file, work.visit)
	return work.uses
}

func (c *collector) visit(node ast.Node) bool {
	switch typed := node.(type) {
	case *ast.GenDecl:
		return !blankAssertion(typed)
	case *ast.FuncDecl:
		c.scope(signatureResults(c.info, typed.Name), typed.Body)
		return false
	case *ast.FuncLit:
		c.scope(literalResults(c.info, typed), typed.Body)
		return false
	}
	c.collectBindings(node)
	return true
}

func (c *collector) scope(results *types.Tuple, body *ast.BlockStmt) {
	c.results = append(c.results, results)
	if body != nil {
		ast.Inspect(body, c.visit)
	}
	c.results = c.results[:len(c.results)-1]
}

func (c *collector) collectBindings(node ast.Node) {
	switch typed := node.(type) {
	case *ast.ValueSpec:
		c.recordSpec(typed)
	case *ast.AssignStmt:
		c.recordAssign(typed)
	case *ast.CallExpr:
		c.recordCall(typed)
	default:
		c.collectProduced(node)
	}
}

func (c *collector) collectProduced(node ast.Node) {
	switch typed := node.(type) {
	case *ast.CompositeLit:
		c.recordComposite(typed)
	case *ast.ReturnStmt:
		c.recordReturn(typed)
	}
}

func (c *collector) record(target types.Type, source ast.Expr) {
	port, ok := target.Underlying().(*types.Interface)
	concrete := c.info.TypeOf(source)
	if !ok || concrete == nil || types.IsInterface(concrete) {
		return
	}
	c.uses = append(c.uses, interfaceUse{
		concrete: concrete,
		port:     port,
	})
}

func blankAssertion(declaration *ast.GenDecl) bool {
	return declaration.Tok == token.VAR && !slices.ContainsFunc(declaration.Specs, notBlankAssertion)
}

func notBlankAssertion(spec ast.Spec) bool {
	value, ok := spec.(*ast.ValueSpec)
	return !ok || value.Type == nil || slices.ContainsFunc(value.Names, notBlank)
}

func notBlank(name *ast.Ident) bool {
	return name.Name != blankName
}

func (c *collector) recordSpec(spec *ast.ValueSpec) {
	for index, name := range spec.Names {
		object := c.info.Defs[name]
		if object == nil || index >= len(spec.Values) {
			continue
		}
		c.record(object.Type(), spec.Values[index])
	}
}

func (c *collector) recordAssign(assign *ast.AssignStmt) {
	if len(assign.Lhs) != len(assign.Rhs) {
		return
	}
	for index, target := range assign.Lhs {
		if targetType := c.info.TypeOf(target); targetType != nil {
			c.record(targetType, assign.Rhs[index])
		}
	}
}

func (c *collector) recordCall(call *ast.CallExpr) {
	if c.recordConversion(call) {
		return
	}
	signature, ok := c.info.TypeOf(call.Fun).(*types.Signature)
	if !ok {
		return
	}
	c.recordArguments(signature, call.Args)
}

func (c *collector) recordConversion(call *ast.CallExpr) bool {
	value, ok := c.info.Types[call.Fun]
	if !ok || !value.IsType() || len(call.Args) != 1 {
		return false
	}
	c.record(value.Type, call.Args[0])
	return true
}

func (c *collector) recordArguments(signature *types.Signature, arguments []ast.Expr) {
	for index, argument := range arguments {
		if parameter := parameterAt(signature, index); parameter != nil {
			c.record(parameter, argument)
		}
	}
}

func parameterAt(signature *types.Signature, index int) types.Type {
	parameters := signature.Params()
	fixed := parameters.Len()
	if signature.Variadic() {
		fixed--
	}
	if index < fixed {
		return parameters.At(index).Type()
	}
	if !signature.Variadic() {
		return nil
	}
	return variadicElement(parameters.At(fixed).Type())
}

func variadicElement(last types.Type) types.Type {
	variadic, ok := last.(*types.Slice)
	if !ok {
		return nil
	}
	return variadic.Elem()
}

func (c *collector) recordComposite(literal *ast.CompositeLit) {
	literalType := c.info.TypeOf(literal)
	if literalType == nil {
		return
	}
	for index, element := range literal.Elts {
		value := expr.ElementValue(element)
		if target := c.elementType(literalType.Underlying(), element, index); target != nil {
			c.record(target, value)
		}
	}
}

func (c *collector) elementType(underlying types.Type, element ast.Expr, index int) types.Type {
	switch typed := underlying.(type) {
	case *types.Slice:
		return typed.Elem()
	case *types.Array:
		return typed.Elem()
	case *types.Map:
		return typed.Elem()
	case *types.Struct:
		return c.fieldType(typed, element, index)
	}
	return nil
}

func (c *collector) fieldType(structure *types.Struct, element ast.Expr, index int) types.Type {
	if pair, ok := element.(*ast.KeyValueExpr); ok {
		return c.keyedFieldType(pair)
	}
	if index < structure.NumFields() {
		return structure.Field(index).Type()
	}
	return nil
}

func (c *collector) keyedFieldType(pair *ast.KeyValueExpr) types.Type {
	key, ok := pair.Key.(*ast.Ident)
	if !ok || c.info.Uses[key] == nil {
		return nil
	}
	return c.info.Uses[key].Type()
}

func signatureResults(info *types.Info, name *ast.Ident) *types.Tuple {
	function, ok := info.Defs[name].(*types.Func)
	if !ok {
		return nil
	}
	return signatureOf(function).Results()
}

func literalResults(info *types.Info, literal *ast.FuncLit) *types.Tuple {
	signature, ok := info.TypeOf(literal).(*types.Signature)
	if !ok {
		return nil
	}
	return signature.Results()
}

func (c *collector) recordReturn(returned *ast.ReturnStmt) {
	if len(c.results) == 0 {
		return
	}
	results := c.results[len(c.results)-1]
	if results == nil || results.Len() != len(returned.Results) {
		return
	}
	for index, value := range returned.Results {
		c.record(results.At(index).Type(), value)
	}
}
