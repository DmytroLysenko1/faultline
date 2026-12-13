package main

import (
	"go/ast"
	"go/types"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const portRule = "port"

type portUsers map[*types.TypeName]map[string]bool

type packageInterfaces map[string][]*types.TypeName

type apiEntry struct {
	owner     types.Object
	signature types.Type
}

type packageAPI map[string][]apiEntry

type portIndex struct {
	interfaces packageInterfaces
	api        packageAPI
	imported   map[types.Object]bool
	concrete   packageInterfaces
}

type portProducts map[*types.TypeName][]*types.TypeName

type portScan struct {
	declared portProducts
	concrete packageInterfaces
}

type elementType interface {
	Elem() types.Type
}

func borrowedPorts(sources []source, measured map[string]int) {
	index := indexPorts(sources)
	scan := portScan{
		declared: index.declared(),
		concrete: index.concrete,
	}
	users := portUsers{}
	for _, src := range sources {
		if !repopath.Harness(path.Dir(src.name)) {
			users.collect(src, scan)
		}
	}
	for port, packages := range users {
		measured[portKey(port, packages)] = len(packages)
	}
}

func portKey(port *types.TypeName, packages map[string]bool) string {
	sites := strings.Join(slices.Sorted(maps.Keys(packages)), " ")
	return portRule + " " + port.Pkg().Path() + "." + port.Name() + " " + sites
}

func indexPorts(sources []source) portIndex {
	index := portIndex{
		interfaces: packageInterfaces{},
		api:        packageAPI{},
		imported:   map[types.Object]bool{},
		concrete:   packageInterfaces{},
	}
	for _, src := range sources {
		if !repopath.Harness(path.Dir(src.name)) {
			index.add(src)
		}
	}
	return index
}

func (p portIndex) add(src source) {
	p.markImported(src)
	info, pkgPath := src.pkg.Info, src.pkg.Path
	for _, declaration := range src.file.Decls {
		p.interfaces[pkgPath] = append(p.interfaces[pkgPath], interfaceNames(info, declaration)...)
		p.concrete[pkgPath] = append(p.concrete[pkgPath], concreteNames(info, declaration)...)
		p.api[pkgPath] = append(p.api[pkgPath], exportedAPI(info, declaration)...)
	}
}

func (p portIndex) declared() portProducts {
	declared := portProducts{}
	for _, names := range p.interfaces {
		p.declareExported(names, declared)
	}
	return declared
}

func (p portIndex) declareExported(names []*types.TypeName, declared portProducts) {
	for _, port := range names {
		if port.Exported() {
			declared[port] = p.products(port)
		}
	}
}

func (p portIndex) products(port *types.TypeName) []*types.TypeName {
	var products []*types.TypeName
	for _, sibling := range p.interfaces[port.Pkg().Path()] {
		if sibling != port && methodsMention(sibling, port) && p.reachable(sibling, port) {
			products = append(products, sibling)
		}
	}
	return products
}

func (p portIndex) reachable(sibling, port *types.TypeName) bool {
	return slices.ContainsFunc(p.api[sibling.Pkg().Path()], func(entry apiEntry) bool {
		return p.reaches(entry, sibling, port)
	})
}

func (p portIndex) reaches(entry apiEntry, sibling, port *types.TypeName) bool {
	foreign := entry.owner != port && entry.owner != sibling
	return foreign && p.imported[entry.owner] && typeMentions(entry.signature, sibling)
}

func (p portIndex) markImported(src source) {
	for _, object := range src.pkg.Info.Uses {
		if object.Pkg() != nil && object.Pkg().Path() != src.pkg.Path {
			p.imported[object] = true
		}
	}
}

func exportedAPI(info *types.Info, declaration ast.Decl) []apiEntry {
	switch typed := declaration.(type) {
	case *ast.FuncDecl:
		return exportedFunc(info, typed)
	case *ast.GenDecl:
		return exportedSpecs(info, typed)
	}
	return nil
}

func exportedFunc(info *types.Info, declaration *ast.FuncDecl) []apiEntry {
	function, ok := info.Defs[declaration.Name].(*types.Func)
	if !ok || !function.Exported() || !exportedReceiver(function) {
		return nil
	}
	return []apiEntry{{
		owner:     function,
		signature: function.Type(),
	}}
}

func exportedReceiver(function *types.Func) bool {
	receiver := function.Signature().Recv()
	if receiver == nil {
		return true
	}
	receiverType := receiver.Type()
	if pointer, isPointer := receiverType.(*types.Pointer); isPointer {
		receiverType = pointer.Elem()
	}
	named, isNamed := types.Unalias(receiverType).(*types.Named)
	return isNamed && named.Obj().Exported()
}

func exportedSpecs(info *types.Info, declaration *ast.GenDecl) []apiEntry {
	entries := make([]apiEntry, 0, len(declaration.Specs))
	for _, spec := range declaration.Specs {
		entries = append(entries, exportedSpec(info, spec)...)
	}
	return entries
}

func exportedSpec(info *types.Info, spec ast.Spec) []apiEntry {
	switch typed := spec.(type) {
	case *ast.TypeSpec:
		return exportedTypeParts(info.Defs[typed.Name])
	case *ast.ValueSpec:
		entries := make([]apiEntry, 0, len(typed.Names))
		for _, name := range typed.Names {
			entries = append(entries, exportedValue(info.Defs[name])...)
		}
		return entries
	}
	return nil
}

func exportedValue(object types.Object) []apiEntry {
	if object == nil || !object.Exported() {
		return nil
	}
	return []apiEntry{{
		owner:     object,
		signature: object.Type(),
	}}
}

func exportedTypeParts(object types.Object) []apiEntry {
	if object == nil || !object.Exported() {
		return nil
	}
	switch underlying := object.Type().Underlying().(type) {
	case *types.Struct:
		return structParts(object, underlying)
	case *types.Interface:
		return interfaceParts(object, underlying)
	}
	return []apiEntry{{
		owner:     object,
		signature: object.Type().Underlying(),
	}}
}

func structParts(object types.Object, underlying *types.Struct) []apiEntry {
	var entries []apiEntry
	for field := range underlying.Fields() {
		if field.Exported() {
			entries = append(entries, apiEntry{
				owner:     object,
				signature: field.Type(),
			})
		}
	}
	return entries
}

func interfaceParts(object types.Object, underlying *types.Interface) []apiEntry {
	var entries []apiEntry
	for method := range underlying.ExplicitMethods() {
		entries = append(entries, apiEntry{
			owner:     object,
			signature: method.Type(),
		})
	}
	return entries
}

func methodsMention(sibling *types.TypeName, port *types.TypeName) bool {
	declared := sibling.Type().Underlying().(*types.Interface)
	for method := range declared.ExplicitMethods() {
		if typeMentions(method.Type(), port) {
			return true
		}
	}
	return false
}

func typeMentions(typ types.Type, port *types.TypeName) bool {
	switch typed := types.Unalias(typ).(type) {
	case *types.Named:
		return namedMentions(typed, port)
	case *types.Map:
		return mapMentions(typed, port)
	case *types.Signature:
		return signatureMentions(typed, port)
	case elementType:
		return typeMentions(typed.Elem(), port)
	}
	return false
}

func namedMentions(named *types.Named, port *types.TypeName) bool {
	return named.Obj() == port || listMentionsPort(named.TypeArgs(), port)
}

func mapMentions(mapping *types.Map, port *types.TypeName) bool {
	return typeMentions(mapping.Key(), port) || typeMentions(mapping.Elem(), port)
}

func signatureMentions(signature *types.Signature, port *types.TypeName) bool {
	return tupleMentions(signature.Params(), port) || tupleMentions(signature.Results(), port)
}

func listMentionsPort(arguments *types.TypeList, port *types.TypeName) bool {
	for argument := range arguments.Types() {
		if typeMentions(argument, port) {
			return true
		}
	}
	return false
}

func tupleMentions(tuple *types.Tuple, port *types.TypeName) bool {
	for variable := range tuple.Variables() {
		if typeMentions(variable.Type(), port) {
			return true
		}
	}
	return false
}

func interfaceNames(info *types.Info, declaration ast.Decl) []*types.TypeName {
	return slices.DeleteFunc(declaredTypes(info, declaration), func(name *types.TypeName) bool {
		return !isMethodInterface(name.Type())
	})
}

func concreteNames(info *types.Info, declaration ast.Decl) []*types.TypeName {
	return slices.DeleteFunc(declaredTypes(info, declaration), func(name *types.TypeName) bool {
		return types.IsInterface(name.Type())
	})
}

func declaredTypes(info *types.Info, declaration ast.Decl) []*types.TypeName {
	general, ok := declaration.(*ast.GenDecl)
	if !ok {
		return nil
	}
	names := make([]*types.TypeName, 0, len(general.Specs))
	for _, spec := range general.Specs {
		if name, declared := declaredType(info, spec); declared {
			names = append(names, name)
		}
	}
	return names
}

func declaredType(info *types.Info, spec ast.Spec) (*types.TypeName, bool) {
	typeSpec, isType := spec.(*ast.TypeSpec)
	if !isType || typeSpec.Assign.IsValid() {
		return nil, false
	}
	name, isName := info.Defs[typeSpec.Name].(*types.TypeName)
	return name, isName
}

func isMethodInterface(typ types.Type) bool {
	underlying, ok := typ.Underlying().(*types.Interface)
	return ok && underlying.IsMethodSet()
}

func (u portUsers) collect(src source, scan portScan) {
	ast.Inspect(src.file, func(node ast.Node) bool {
		if identifier, ok := node.(*ast.Ident); ok {
			u.add(src, scan, identifier)
		}
		return true
	})
}

func (u portUsers) add(src source, scan portScan, identifier *ast.Ident) {
	port, ok := usedPort(src.pkg.Info, identifier)
	if !ok {
		return
	}
	if !scan.borrowed(src.pkg.Path, port) {
		return
	}
	if u[port] == nil {
		u[port] = map[string]bool{}
	}
	u[port][path.Dir(src.name)] = true
}

func (s portScan) borrowed(pkgPath string, port *types.TypeName) bool {
	products, isPort := s.declared[port]
	return isPort && port.Pkg().Path() != pkgPath && !implementsAny(s.concrete[pkgPath], products)
}

func usedPort(info *types.Info, identifier *ast.Ident) (*types.TypeName, bool) {
	used, ok := info.Uses[identifier].(*types.TypeName)
	if !ok {
		return nil, false
	}
	named, isNamed := types.Unalias(used.Type()).(*types.Named)
	if !isNamed {
		return nil, false
	}
	return named.Origin().Obj(), true
}

func implementsAny(candidates []*types.TypeName, products []*types.TypeName) bool {
	return slices.ContainsFunc(products, func(product *types.TypeName) bool {
		return implementedBy(candidates, product.Type().Underlying().(*types.Interface))
	})
}

func implementedBy(candidates []*types.TypeName, contract *types.Interface) bool {
	return slices.ContainsFunc(candidates, func(candidate *types.TypeName) bool {
		return types.Implements(candidate.Type(), contract) || types.Implements(types.NewPointer(candidate.Type()), contract)
	})
}
