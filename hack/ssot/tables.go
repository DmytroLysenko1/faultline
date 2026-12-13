package main

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	minSharedVariants = 2
	tableRule         = "table"
	setSignature      = "bool"
	indexSide         = "int"
	globalRule        = "global"
)

type variantSet map[string]bool

type tableRole uint8

const (
	keyRole tableRole = iota
	valueRole
)

type variantUse struct {
	expression ast.Expr
	role       tableRole
	signature  string
}

type table struct {
	variants   variantSet
	role       tableRole
	signature  string
	pkgPath    string
	complete   bool
	definition bool
}

type literalSides struct {
	key   string
	value string
}

type tableSites map[string]map[string]*table

type variantKinds map[string]*types.Named

func variantTables(sources []source, measured map[string]int) {
	sites := tableSites{}
	kinds := variantKinds{}
	for _, src := range sources {
		for _, declaration := range src.file.Decls {
			collectTables(src, declaration, sites, kinds)
		}
	}
	for typeName, owners := range sites {
		markComplete(owners, kinds[typeName])
		recordGroup(typeName, sharingOwners(owners), measured)
	}
}

func recordGroup(typeName string, group []string, measured map[string]int) {
	if len(group) > 1 {
		measured[tableRule+" "+typeName+" "+strings.Join(group, " ")] = len(group)
	}
}

func collectTables(src source, declaration ast.Decl, sites tableSites, kinds variantKinds) {
	owner := src.owner(declaration)
	for _, use := range namedTables(src.pkg.Info, declaration) {
		addVariant(src, use, owner, sites, kinds)
	}
}

func namedTables(info *types.Info, declaration ast.Decl) []variantUse {
	switch typed := declaration.(type) {
	case *ast.GenDecl:
		return varTables(info, typed)
	case *ast.FuncDecl:
		return funcTables(info, typed)
	}
	return nil
}

func varTables(info *types.Info, declaration *ast.GenDecl) []variantUse {
	if declaration.Tok != token.VAR {
		return nil
	}
	var entries []variantUse
	for _, spec := range declaration.Specs {
		entries = append(entries, specTables(info, spec)...)
	}
	return entries
}

func specTables(info *types.Info, spec ast.Spec) []variantUse {
	value, ok := spec.(*ast.ValueSpec)
	if !ok {
		return nil
	}
	var entries []variantUse
	for _, initial := range value.Values {
		entries = append(entries, literalVariants(info, initial)...)
	}
	return entries
}

func funcTables(info *types.Info, function *ast.FuncDecl) []variantUse {
	if function.Body == nil {
		return nil
	}
	entries := containsLists(info, function.Body)
	statements := function.Body.List
	if len(statements) == 0 || !fallbackOnly(info, statements[1:]) {
		return entries
	}
	return append(entries, leadingTables(info, function, statements[0])...)
}

func leadingTables(info *types.Info, function *ast.FuncDecl, statement ast.Stmt) []variantUse {
	switch typed := statement.(type) {
	case *ast.ReturnStmt:
		return returnedTables(info, typed)
	case *ast.SwitchStmt:
		return switchVariants(info, typed, resultSignature(info, function))
	}
	return nil
}

func returnedTables(info *types.Info, statement *ast.ReturnStmt) []variantUse {
	entries := make([]variantUse, 0, len(statement.Results))
	for _, result := range statement.Results {
		entries = append(entries, literalVariants(info, result)...)
		entries = append(entries, predicateVariants(info, result)...)
	}
	return entries
}

func fallbackOnly(info *types.Info, rest []ast.Stmt) bool {
	return len(rest) == 0 || constantReturn(info, rest)
}

func containsLists(info *types.Info, body *ast.BlockStmt) []variantUse {
	var entries []variantUse
	ast.Inspect(body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if ok && membership(info, call) {
			entries = append(entries, asSet(literalVariants(info, call.Args[0]))...)
		}
		return true
	})
	return entries
}

func membership(info *types.Info, call *ast.CallExpr) bool {
	identifier := expr.NameOf(call.Fun)
	return identifier != nil && symbols.Membership().Uses(info, identifier) && len(call.Args) > 0
}

func predicateVariants(info *types.Info, result ast.Expr) []variantUse {
	var compared []ast.Expr
	if !equalityChain(info, ast.Unparen(result), &compared) || len(compared) < minSharedVariants {
		return nil
	}
	return keyUses(compared, setSignature)
}

func equalityChain(info *types.Info, expression ast.Expr, compared *[]ast.Expr) bool {
	binary, ok := expression.(*ast.BinaryExpr)
	if !ok {
		return false
	}
	switch binary.Op {
	case token.LOR:
		return equalityChain(info, ast.Unparen(binary.X), compared) && equalityChain(info, ast.Unparen(binary.Y), compared)
	case token.EQL:
		return comparedConstant(info, binary, compared)
	default:
		return false
	}
}

func comparedConstant(info *types.Info, binary *ast.BinaryExpr, compared *[]ast.Expr) bool {
	for _, side := range []ast.Expr{binary.X, binary.Y} {
		if _, ok := constantOf(info, side); ok {
			*compared = append(*compared, side)
			return true
		}
	}
	return false
}

func resultSignature(info *types.Info, function *ast.FuncDecl) string {
	object, ok := info.Defs[function.Name].(*types.Func)
	if !ok {
		return ""
	}
	results := object.Signature().Results()
	if results.Len() == 1 {
		return typeName(results.At(0).Type())
	}
	return typeName(results)
}

func switchVariants(info *types.Info, statement *ast.SwitchStmt, signature string) []variantUse {
	var entries []ast.Expr
	for _, clause := range statement.Body.List {
		caseClause := clause.(*ast.CaseClause)
		if !constantReturn(info, caseClause.Body) {
			return nil
		}
		entries = append(entries, caseClause.List...)
	}
	return keyUses(entries, signature)
}

func constantReturn(info *types.Info, body []ast.Stmt) bool {
	if len(body) != 1 {
		return false
	}
	returned, ok := body[0].(*ast.ReturnStmt)
	if !ok {
		return false
	}
	for _, result := range returned.Results {
		if !staticValue(info, result) {
			return false
		}
	}
	return true
}

func staticValue(info *types.Info, expression ast.Expr) bool {
	if constantOrNil(info, expression) {
		return true
	}
	identifier := expr.NameOf(expression)
	if identifier == nil {
		return false
	}
	object := info.Uses[identifier]
	return object != nil && object.Parent() == object.Pkg().Scope()
}

func constantOrNil(info *types.Info, expression ast.Expr) bool {
	typed, ok := info.Types[expression]
	return ok && (typed.Value != nil || typed.IsNil())
}

func literalVariants(info *types.Info, expression ast.Expr) []variantUse {
	literal, ok := ast.Unparen(expression).(*ast.CompositeLit)
	if !ok {
		return nil
	}
	literalType := info.TypeOf(literal)
	if literalType == nil {
		return nil
	}
	if _, isStruct := literalType.Underlying().(*types.Struct); isStruct {
		return fieldTables(info, literal)
	}
	sides, isCollection := sidesOf(literalType)
	if !isCollection {
		return nil
	}
	return collectionVariants(info, literal, sides)
}

func sidesOf(literalType types.Type) (literalSides, bool) {
	switch collection := literalType.Underlying().(type) {
	case *types.Map:
		return literalSides{
			key:   typeName(collection.Key()),
			value: memberSignature(collection.Elem()),
		}, true
	case *types.Slice:
		return literalSides{
			key:   indexSide,
			value: typeName(collection.Elem()),
		}, true
	case *types.Array:
		return literalSides{
			key:   indexSide,
			value: typeName(collection.Elem()),
		}, true
	}
	return literalSides{}, false
}

func collectionVariants(info *types.Info, literal *ast.CompositeLit, sides literalSides) []variantUse {
	keys, values := splitElements(literal.Elts)
	if len(keys) == 0 {
		return rowUses(info, values, keyRole, setSignature)
	}
	if namedCount(info, keys) > 0 {
		return keyUses(keys, sides.value)
	}
	rows := distinctConstants(info, rowUses(info, values, valueRole, sides.key))
	if namedCount(info, expressionsOf(rows)) > 0 {
		return rows
	}
	return keyUses(keys, sides.value)
}

func splitElements(elements []ast.Expr) (keys, values []ast.Expr) {
	values = make([]ast.Expr, 0, len(elements))
	for _, element := range elements {
		pair, keyed := element.(*ast.KeyValueExpr)
		if !keyed {
			values = append(values, element)
			continue
		}
		keys = append(keys, pair.Key)
		values = append(values, pair.Value)
	}
	return keys, values
}

func asSet(uses []variantUse) []variantUse {
	for index := range uses {
		uses[index].signature = setSignature
	}
	return uses
}

func memberSignature(element types.Type) string {
	fields, isStruct := element.Underlying().(*types.Struct)
	if isStruct && fields.NumFields() == 0 {
		return setSignature
	}
	return typeName(element)
}

func typeName(typ types.Type) string {
	return types.TypeString(typ, nil)
}

func fieldTables(info *types.Info, literal *ast.CompositeLit) []variantUse {
	entries := make([]variantUse, 0, len(literal.Elts))
	for _, element := range literal.Elts {
		entries = append(entries, literalVariants(info, expr.ElementValue(element))...)
	}
	return entries
}

func rowUses(info *types.Info, values []ast.Expr, plain tableRole, side string) []variantUse {
	var uses []variantUse
	for _, value := range values {
		row, ok := ast.Unparen(value).(*ast.CompositeLit)
		if !ok {
			uses = append(uses, variantUse{
				expression: value,
				role:       plain,
				signature:  side,
			})
			continue
		}
		use, found := firstVariantField(info, row)
		if found {
			uses = append(uses, use)
		}
	}
	return uses
}

func firstVariantField(info *types.Info, row *ast.CompositeLit) (variantUse, bool) {
	for index, element := range row.Elts {
		field := expr.ElementValue(element)
		if _, constant := constantOf(info, field); !constant {
			continue
		}
		use := variantUse{
			expression: field,
			role:       valueRole,
			signature:  otherFields(info, row, index),
		}
		if index == 0 {
			use.role = keyRole
		}
		return use, true
	}
	return variantUse{}, false
}

func otherFields(info *types.Info, row *ast.CompositeLit, variantIndex int) string {
	var others []string
	for index, element := range row.Elts {
		if index != variantIndex {
			others = append(others, typeName(info.TypeOf(expr.ElementValue(element))))
		}
	}
	return strings.Join(others, ",")
}

func keyUses(expressions []ast.Expr, signature string) []variantUse {
	uses := make([]variantUse, 0, len(expressions))
	for _, expression := range expressions {
		uses = append(uses, variantUse{
			expression: expression,
			role:       keyRole,
			signature:  signature,
		})
	}
	return uses
}

func expressionsOf(uses []variantUse) []ast.Expr {
	expressions := make([]ast.Expr, 0, len(uses))
	for _, use := range uses {
		expressions = append(expressions, use.expression)
	}
	return expressions
}

func namedCount(info *types.Info, expressions []ast.Expr) int {
	count := 0
	for _, expression := range expressions {
		variant, ok := constantOf(info, expression)
		if !ok {
			continue
		}
		if _, named := variant.Type().(*types.Named); named {
			count++
		}
	}
	return count
}

func distinctConstants(info *types.Info, uses []variantUse) []variantUse {
	seen := map[types.Object]bool{}
	for _, use := range uses {
		variant, ok := constantOf(info, use.expression)
		if !ok || seen[variant] {
			return nil
		}
		seen[variant] = true
	}
	return uses
}

func addVariant(src source, use variantUse, owner string, sites tableSites, kinds variantKinds) {
	variant, ok := constantOf(src.pkg.Info, use.expression)
	if !ok {
		return
	}
	typeName := types.TypeString(variant.Type(), nil)
	if named, isNamed := variant.Type().(*types.Named); isNamed {
		kinds[typeName] = named
	}
	if sites[typeName] == nil {
		sites[typeName] = map[string]*table{}
	}
	if sites[typeName][owner] == nil {
		sites[typeName][owner] = &table{
			variants:  variantSet{},
			role:      use.role,
			signature: use.signature,
			pkgPath:   src.pkg.Path,
		}
	}
	sites[typeName][owner].variants[variant.Pkg().Path()+"."+variant.Name()] = true
}

func constantOf(info *types.Info, expression ast.Expr) (*types.Const, bool) {
	identifier := expr.NameOf(expression)
	if identifier == nil {
		return nil, false
	}
	variant, ok := info.Uses[identifier].(*types.Const)
	if !ok || variant.Pkg() == nil {
		return nil, false
	}
	return variant, variantType(variant.Type())
}

func variantType(typ types.Type) bool {
	if _, named := typ.(*types.Named); named {
		basic, isBasic := typ.Underlying().(*types.Basic)
		return !isBasic || basic.Info()&types.IsBoolean == 0
	}
	basic, ok := typ.(*types.Basic)
	return ok && (basic.Kind() == types.String || basic.Kind() == types.UntypedString)
}

func markComplete(owners map[string]*table, kind *types.Named) {
	if kind == nil || kind.Obj().Pkg() == nil {
		return
	}
	members := enumeration(kind)
	for _, entry := range owners {
		entry.complete = covers(entry.variants, members)
		entry.definition = entry.complete && entry.pkgPath == kind.Obj().Pkg().Path()
	}
}

func covers(variants variantSet, members []string) bool {
	for _, member := range members {
		if !variants[member] {
			return false
		}
	}
	return len(members) > 0
}

func enumeration(kind *types.Named) []string {
	members := constantsOf(kind)
	names := make([]string, 0, len(members))
	for _, member := range members {
		if !countSentinel(member, len(members)-1) {
			names = append(names, member.Pkg().Path()+"."+member.Name())
		}
	}
	return names
}

func constantsOf(kind *types.Named) []*types.Const {
	scope := kind.Obj().Pkg().Scope()
	var members []*types.Const
	for _, name := range scope.Names() {
		member, ok := scope.Lookup(name).(*types.Const)
		if ok && types.Identical(member.Type(), kind) {
			members = append(members, member)
		}
	}
	return members
}

func countSentinel(member *types.Const, others int) bool {
	value, exact := constant.Int64Val(constant.ToInt(member.Val()))
	return exact && value == int64(others)
}

func sharingOwners(owners map[string]*table) []string {
	var group []string
	names := slices.Sorted(maps.Keys(owners))
	for _, name := range names {
		if sharesWithAnother(name, owners) {
			group = append(group, name)
		}
	}
	return group
}

func sharesWithAnother(name string, owners map[string]*table) bool {
	for other, entry := range owners {
		if other != name && sharesVariants(owners[name], entry) {
			return true
		}
	}
	return false
}

func sharesVariants(first, second *table) bool {
	return comparableTables(first, second) && sharedKeys(first.variants, second.variants) >= minSharedVariants
}

func comparableTables(first, second *table) bool {
	if first.definition || second.definition {
		return copiedDefinition(first, second)
	}
	return first.role == second.role && first.signature == second.signature
}

func copiedDefinition(first, second *table) bool {
	if copiedColumn(first, second) || copiedColumn(second, first) {
		return true
	}
	return completeTwins(first, second)
}

func completeTwins(first, second *table) bool {
	if !first.complete || !second.complete {
		return false
	}
	return first.definition && second.definition || first.signature == second.signature
}

func copiedColumn(definition, copy *table) bool {
	return definition.definition && !copy.definition && copy.role == keyRole &&
		slices.Contains(strings.Split(definition.signature, ","), copy.signature)
}

func packageGlobals(sources []source, measured map[string]int) {
	for _, src := range sources {
		for _, general := range src.generals() {
			recordGlobals(src, general, measured)
		}
	}
}

func recordGlobals(src source, declaration *ast.GenDecl, measured map[string]int) {
	for _, spec := range declaration.Specs {
		if value, ok := spec.(*ast.ValueSpec); ok {
			recordValueGlobals(src, value, measured)
		}
	}
}

func recordValueGlobals(src source, value *ast.ValueSpec, measured map[string]int) {
	for index, name := range value.Names {
		if mutableGlobal(src.pkg.Info, value, index) {
			measured[globalRule+" "+src.name+" "+name.Name] = 1
		}
	}
}

func mutableGlobal(info *types.Info, value *ast.ValueSpec, index int) bool {
	name := value.Names[index]
	variable, isVar := info.Defs[name].(*types.Var)
	return isVar && name.Name != "_" && !sentinel(info, variable, value, index)
}

func sentinel(info *types.Info, variable *types.Var, value *ast.ValueSpec, index int) bool {
	if !expr.IsErrorType(variable.Type()) {
		return false
	}
	if index >= len(value.Values) || info.TypeOf(value.Values[index]) == nil {
		return true
	}
	switch info.TypeOf(value.Values[index]).Underlying().(type) {
	case *types.Map, *types.Slice, *types.Array:
		return false
	}
	return true
}
