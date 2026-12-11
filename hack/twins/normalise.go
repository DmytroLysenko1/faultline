package main

import (
	"go/ast"
	"go/token"
	"reflect"
	"strconv"
	"strings"
)

const (
	localPrefix = "v"
	ownPrefix   = "own"
)

type unit struct {
	name     string
	receiver *ast.FieldList
	kind     *ast.FuncType
	body     *ast.BlockStmt
	node     ast.Node
}

type fingerprint struct {
	text  string
	nodes int
}

type normaliser struct {
	locals map[string]bool
	own    map[string]bool
	names  map[string]int
	owned  map[string]int
	b      strings.Builder
	nodes  int
}

func fingerprintOf(declared unit, own map[string]bool) fingerprint {
	n := &normaliser{
		locals: localNames(declared),
		own:    own,
		names:  map[string]int{},
		owned:  map[string]int{},
	}
	n.signature(declared)
	ast.Walk(n, declared.body)
	return fingerprint{
		text:  n.b.String(),
		nodes: n.nodes,
	}
}

func (n *normaliser) ident(name string) string {
	if n.locals[name] {
		return localPrefix + strconv.Itoa(indexOf(n.names, name))
	}
	if n.own[name] {
		return ownPrefix + strconv.Itoa(indexOf(n.owned, name))
	}
	return name
}

func indexOf(names map[string]int, name string) int {
	index, ok := names[name]
	if !ok {
		index = len(names)
		names[name] = index
	}
	return index
}

func (n *normaliser) Visit(node ast.Node) ast.Visitor {
	if node == nil {
		n.b.WriteString(")")
		return nil
	}
	n.nodes++
	n.b.WriteString("(" + reflect.TypeOf(node).Elem().Name())
	if n.closed(node) {
		return nil
	}
	n.b.WriteString(n.label(node))
	return n
}

func (n *normaliser) closed(node ast.Node) bool {
	switch typed := node.(type) {
	case *ast.SelectorExpr:
		n.selector(typed)
		return true
	case *ast.KeyValueExpr:
		return n.keyed(typed)
	}
	return false
}

func (n *normaliser) selector(selector *ast.SelectorExpr) {
	n.b.WriteString("." + selector.Sel.Name)
	base, isIdent := selector.X.(*ast.Ident)
	if isIdent && !n.locals[base.Name] {
		n.nodes++
		n.b.WriteString("(Ident " + base.Name + "))")
		return
	}
	ast.Walk(n, selector.X)
	n.b.WriteString(")")
}

func (n *normaliser) keyed(pair *ast.KeyValueExpr) bool {
	key, ok := pair.Key.(*ast.Ident)
	if !ok {
		return false
	}
	n.b.WriteString(" key:" + key.Name)
	ast.Walk(n, pair.Value)
	n.b.WriteString(")")
	return true
}

func (n *normaliser) label(node ast.Node) string {
	switch typed := node.(type) {
	case *ast.Ident:
		return " " + n.ident(typed.Name)
	case *ast.BasicLit:
		return " " + typed.Value
	}
	return operator(node)
}

func operator(node ast.Node) string {
	switch typed := node.(type) {
	case *ast.BinaryExpr:
		return " " + typed.Op.String()
	case *ast.UnaryExpr:
		return " " + typed.Op.String()
	case *ast.AssignStmt:
		return " " + typed.Tok.String()
	}
	return ""
}

func (n *normaliser) signature(declared unit) {
	n.nodes++
	n.b.WriteString("(FuncType")
	defer n.b.WriteString(")")
	params := &ast.FieldList{}
	if declared.receiver != nil {
		params.List = append(params.List, declared.receiver.List...)
	}
	if declared.kind.Params != nil {
		params.List = append(params.List, declared.kind.Params.List...)
	}
	ast.Walk(n, params)
	if declared.kind.Results != nil {
		ast.Walk(n, declared.kind.Results)
	}
}

func localNames(declared unit) map[string]bool {
	locals := map[string]bool{}
	addFields(locals, declared.receiver)
	ast.Inspect(declared.node, func(node ast.Node) bool {
		addLocals(locals, node)
		return true
	})
	return locals
}

func addLocals(locals map[string]bool, node ast.Node) {
	switch typed := node.(type) {
	case *ast.FuncType:
		addFields(locals, typed.Params)
		addFields(locals, typed.Results)
	case *ast.AssignStmt:
		addDefined(locals, typed)
	case *ast.ValueSpec:
		addIdents(locals, typed.Names)
	case *ast.RangeStmt:
		addExpressions(locals, typed.Key, typed.Value)
	}
}

func addFields(locals map[string]bool, fields *ast.FieldList) {
	if fields == nil {
		return
	}
	for _, field := range fields.List {
		addIdents(locals, field.Names)
	}
}

func addIdents(locals map[string]bool, names []*ast.Ident) {
	for _, name := range names {
		locals[name.Name] = true
	}
}

func addDefined(locals map[string]bool, assign *ast.AssignStmt) {
	if assign.Tok == token.DEFINE {
		addExpressions(locals, assign.Lhs...)
	}
}

func addExpressions(locals map[string]bool, expressions ...ast.Expr) {
	for _, expression := range expressions {
		if identifier, ok := expression.(*ast.Ident); ok {
			locals[identifier.Name] = true
		}
	}
}
