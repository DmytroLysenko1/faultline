package main

import (
	"go/ast"
	"go/token"
	"go/types"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	mainFunc            = "main"
	osPackagePath       = "os"
	realMainFunc        = "realMain"
	argumentsVar        = "Args"
	argumentsFrom       = "1"
	maxMainFuncs        = 2
	wantLookups         = 1
	mainShapeBroken     = mainFile + " outside the whitelist grammar: "
	injectedLookupField = "Lookup"
)

const (
	shapeNamedImport   = "named or dot import"
	shapeDeclaration   = "declaration other than import, main and one constructor"
	shapeMain          = "main is not one statement os.Exit(realMain(X))"
	shapeConstructor   = "X is not a literal or a zero-argument constructor that returns one literal"
	shapeLiteral       = "X is not a composite literal"
	shapePositional    = "positional field"
	shapeFieldValue    = "field value is not an identifier, a package selector or os.Args[1:]"
	shapeEnvRead       = "env read other than Lookup: os.LookupEnv"
	shapeLookupCount   = "not exactly one Lookup: os.LookupEnv"
	shapeArgumentSlice = "slice other than os.Args[1:]"
)

type mainShape struct {
	info    *types.Info
	funcs   map[string]*ast.FuncDecl
	lookups int
	broken  []string
}

func mainShapeOf(info *types.Info, file *ast.File) []string {
	shape := &mainShape{
		info:  info,
		funcs: map[string]*ast.FuncDecl{},
	}
	shape.declarations(file)
	if len(shape.broken) > 0 {
		return shape.broken
	}
	shape.process(shape.funcs[mainFunc])
	if len(shape.broken) == 0 && shape.lookups != wantLookups {
		shape.fail(shapeLookupCount)
	}
	return shape.broken
}

func (s *mainShape) fail(reason string) {
	s.broken = append(s.broken, reason)
}

func (s *mainShape) declarations(file *ast.File) {
	s.imports(file.Imports)
	for _, declaration := range file.Decls {
		s.declaration(declaration)
	}
	if _, found := s.funcs[mainFunc]; !found || len(s.funcs) > maxMainFuncs {
		s.fail(shapeDeclaration)
	}
}

func (s *mainShape) imports(specs []*ast.ImportSpec) {
	for _, spec := range specs {
		if spec.Name != nil {
			s.fail(shapeNamedImport)
		}
	}
}

func (s *mainShape) declaration(declaration ast.Decl) {
	switch typed := declaration.(type) {
	case *ast.GenDecl:
		s.genDeclaration(typed)
	case *ast.FuncDecl:
		s.funcDeclaration(typed)
	}
}

func (s *mainShape) genDeclaration(declaration *ast.GenDecl) {
	if declaration.Tok != token.IMPORT {
		s.fail(shapeDeclaration)
	}
}

func (s *mainShape) funcDeclaration(function *ast.FuncDecl) {
	if function.Recv != nil || function.Body == nil {
		s.fail(shapeDeclaration)
		return
	}
	s.funcs[function.Name.Name] = function
}

func oneStatement(function *ast.FuncDecl) bool {
	return function.Type.Params.NumFields() == 0 && len(function.Body.List) == 1
}

func singleResult(function *ast.FuncDecl) bool {
	return oneStatement(function) && function.Type.Results.NumFields() == 1
}

func (s *mainShape) process(main *ast.FuncDecl) {
	inner, ok := s.realMainCall(main)
	if !ok {
		s.fail(shapeMain)
		return
	}
	s.argument(inner.Args[0])
}

func (s *mainShape) realMainCall(main *ast.FuncDecl) (*ast.CallExpr, bool) {
	if !oneStatement(main) || main.Type.Results.NumFields() != 0 {
		return nil, false
	}
	statement, ok := main.Body.List[0].(*ast.ExprStmt)
	if !ok {
		return nil, false
	}
	exit, ok := s.exitCall(statement.X)
	if !ok {
		return nil, false
	}
	return realMainOf(exit.Args[0])
}

func (s *mainShape) exitCall(expression ast.Expr) (*ast.CallExpr, bool) {
	exit, ok := expression.(*ast.CallExpr)
	return exit, ok && len(exit.Args) == 1 && symbols.Exit().Uses(s.info, expr.NameOf(exit.Fun))
}

func realMainOf(expression ast.Expr) (*ast.CallExpr, bool) {
	inner, ok := expression.(*ast.CallExpr)
	if !ok || len(inner.Args) != 1 {
		return nil, false
	}
	called, named := inner.Fun.(*ast.Ident)
	return inner, named && called.Name == realMainFunc
}

func (s *mainShape) argument(argument ast.Expr) {
	call, isCall := argument.(*ast.CallExpr)
	if !isCall {
		s.literal(argument)
		s.onlyMain()
		return
	}
	s.literal(s.constructed(call))
}

func (s *mainShape) onlyMain() {
	if len(s.funcs) != 1 {
		s.fail(shapeDeclaration)
	}
}

func (s *mainShape) constructed(call *ast.CallExpr) ast.Expr {
	result, ok := s.constructorResult(call)
	if !ok {
		s.fail(shapeConstructor)
		return nil
	}
	return result
}

func (s *mainShape) constructorResult(call *ast.CallExpr) (ast.Expr, bool) {
	constructor, ok := s.constructor(call)
	if !ok || !singleResult(constructor) {
		return nil, false
	}
	returned, isReturn := constructor.Body.List[0].(*ast.ReturnStmt)
	if !isReturn || len(returned.Results) != 1 {
		return nil, false
	}
	return returned.Results[0], true
}

func (s *mainShape) constructor(call *ast.CallExpr) (*ast.FuncDecl, bool) {
	called, named := call.Fun.(*ast.Ident)
	if !named || len(call.Args) != 0 || called.Name == mainFunc {
		return nil, false
	}
	constructor, found := s.funcs[called.Name]
	return constructor, found
}

func addressed(expression ast.Expr) ast.Expr {
	if address, ok := expression.(*ast.UnaryExpr); ok && address.Op == token.AND {
		return address.X
	}
	return expression
}

func (s *mainShape) literal(expression ast.Expr) {
	if expression == nil {
		return
	}
	literal, ok := addressed(expression).(*ast.CompositeLit)
	if !ok {
		s.fail(shapeLiteral)
		return
	}
	for _, element := range literal.Elts {
		s.field(element)
	}
}

func (s *mainShape) field(element ast.Expr) {
	pair, ok := element.(*ast.KeyValueExpr)
	if !ok {
		s.fail(shapePositional)
		return
	}
	switch value := pair.Value.(type) {
	case *ast.Ident:
	case *ast.SelectorExpr:
		s.selector(pair.Key, value)
	case *ast.SliceExpr:
		s.arguments(value)
	default:
		s.fail(shapeFieldValue)
	}
}

func (s *mainShape) selector(key ast.Expr, value *ast.SelectorExpr) {
	if s.importedPackage(value.X) == "" {
		s.fail(shapeFieldValue)
		return
	}
	if !symbols.EnvReads().Uses(s.info, value.Sel) {
		return
	}
	if !s.injectedLookup(key, value) {
		s.fail(shapeEnvRead)
		return
	}
	s.lookups++
}

func (s *mainShape) injectedLookup(key ast.Expr, value *ast.SelectorExpr) bool {
	field, named := key.(*ast.Ident)
	return named && field.Name == injectedLookupField && symbols.EnvInjection().Uses(s.info, value.Sel)
}

func (s *mainShape) arguments(value *ast.SliceExpr) {
	if !s.wholeArguments(value.X) || !fromFirst(value) {
		s.fail(shapeArgumentSlice)
	}
}

func (s *mainShape) wholeArguments(expression ast.Expr) bool {
	selector, ok := expression.(*ast.SelectorExpr)
	return ok && s.importedPackage(selector.X) == osPackagePath && selector.Sel.Name == argumentsVar
}

func fromFirst(value *ast.SliceExpr) bool {
	from, literal := value.Low.(*ast.BasicLit)
	return literal && from.Value == argumentsFrom && value.High == nil && !value.Slice3
}

func (s *mainShape) importedPackage(expression ast.Expr) string {
	identifier, ok := expression.(*ast.Ident)
	if !ok {
		return ""
	}
	imported, ok := s.info.Uses[identifier].(*types.PkgName)
	if !ok {
		return ""
	}
	return imported.Imported().Path()
}
