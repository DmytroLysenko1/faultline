package main

import (
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/printer"
	"go/token"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	minPackages    = 2
	funcLineFormat = "func %d nodes: %s"
	typeLineFormat = "type %d methods: %s"
	fieldSeparator = ";"
	shapeSeparator = "|"
	methodJoiner   = "="
	siteJoiner     = "@"
	memberJoiner   = " "
	positionJoiner = ":"
)

type digest [sha256.Size]byte

type site struct {
	key  packageKey
	name string
	pos  string
}

type group struct {
	size  int
	sites []site
}

type groups map[digest]*group

type typeShape struct {
	site
	fields  string
	methods []string
}

type census struct {
	fset      *token.FileSet
	minNodes  int
	functions groups
	shapes    map[packageKey]map[string]*typeShape
}

func scan(root string, minNodes int) ([]string, error) {
	fset := token.NewFileSet()
	files, err := parseTree(fset, root)
	if err != nil {
		return nil, err
	}
	own := packageNames(files)
	found := &census{
		fset:      fset,
		minNodes:  minNodes,
		functions: groups{},
		shapes:    map[packageKey]map[string]*typeShape{},
	}
	for _, parsed := range files {
		found.addFile(parsed, own[parsed.key])
	}
	return append(found.functions.lines(funcLineFormat), found.typeTwins()...), nil
}

func (g groups) add(key digest, size int, member site) {
	if g[key] == nil {
		g[key] = &group{
			size: size,
		}
	}
	g[key].sites = append(g[key].sites, member)
}

func (g groups) lines(format string) []string {
	var lines []string
	for _, members := range g {
		if joined, ok := members.crossPackage(); ok {
			lines = append(lines, fmt.Sprintf(format, members.size, joined))
		}
	}
	slices.Sort(lines)
	return lines
}

func (g *group) crossPackage() (string, bool) {
	packages := map[packageKey]bool{}
	parts := make([]string, 0, len(g.sites))
	for _, member := range g.sites {
		packages[member.key] = true
		parts = append(parts, member.name+siteJoiner+member.pos)
	}
	if len(packages) < minPackages {
		return "", false
	}
	slices.Sort(parts)
	return strings.Join(parts, memberJoiner), true
}

func (c *census) addFile(parsed parsedFile, own map[string]bool) {
	for _, declared := range units(parsed.file) {
		c.addFunction(parsed, declared, own)
	}
	for _, declaration := range parsed.file.Decls {
		c.addType(parsed, declaration, own)
	}
}

func (c *census) position(parsed parsedFile, node ast.Node) string {
	return parsed.path + positionJoiner + strconv.Itoa(c.fset.Position(node.Pos()).Line)
}

func (c *census) addFunction(parsed parsedFile, declared unit, own map[string]bool) {
	print := fingerprintOf(declared, own)
	if print.nodes < c.minNodes {
		return
	}
	c.functions.add(sha256.Sum256([]byte(print.text)), print.nodes, site{
		key:  parsed.key,
		name: declared.name,
		pos:  c.position(parsed, declared.node),
	})
}

func (c *census) addType(parsed parsedFile, declaration ast.Decl, own map[string]bool) {
	switch typed := declaration.(type) {
	case *ast.GenDecl:
		c.addStructs(parsed, typed)
	case *ast.FuncDecl:
		c.addMethod(parsed, typed, own)
	}
}

func (c *census) addStructs(parsed parsedFile, declaration *ast.GenDecl) {
	for _, spec := range declaration.Specs {
		typeSpec, ok := spec.(*ast.TypeSpec)
		if !ok {
			continue
		}
		if structType, isStruct := typeSpec.Type.(*ast.StructType); isStruct {
			shape := c.shape(parsed.key, typeSpec.Name.Name)
			shape.pos = c.position(parsed, typeSpec)
			shape.fields = strings.Join(c.fieldTypes(structType), fieldSeparator)
		}
	}
}

func (c *census) fieldTypes(structType *ast.StructType) []string {
	var fields []string
	for _, field := range structType.Fields.List {
		var b strings.Builder
		if err := printer.Fprint(&b, c.fset, field.Type); err == nil {
			fields = append(fields, slices.Repeat([]string{b.String()}, max(len(field.Names), 1))...)
		}
	}
	return fields
}

func (c *census) addMethod(parsed parsedFile, method *ast.FuncDecl, own map[string]bool) {
	receiver, ok := symbols.ReceiverName(method)
	if !ok || method.Body == nil {
		return
	}
	declared := unit{
		name:     method.Name.Name,
		receiver: method.Recv,
		kind:     method.Type,
		body:     method.Body,
		node:     method,
	}
	shape := c.shape(parsed.key, receiver)
	shape.methods = append(shape.methods, method.Name.Name+methodJoiner+fingerprintOf(declared, own).text)
}

func (c *census) shape(key packageKey, name string) *typeShape {
	if c.shapes[key] == nil {
		c.shapes[key] = map[string]*typeShape{}
	}
	if c.shapes[key][name] == nil {
		c.shapes[key][name] = &typeShape{
			site: site{
				key:  key,
				name: name,
			},
		}
	}
	return c.shapes[key][name]
}

func (c *census) typeTwins() []string {
	byShape := groups{}
	for _, inPackage := range c.shapes {
		addShapes(byShape, inPackage)
	}
	return byShape.lines(typeLineFormat)
}

func addShapes(into groups, inPackage map[string]*typeShape) {
	for _, shape := range inPackage {
		if shape.pos != "" && len(shape.methods) > 0 {
			into.add(shape.digest(), len(shape.methods), shape.site)
		}
	}
}

func (s *typeShape) digest() digest {
	slices.Sort(s.methods)
	return sha256.Sum256([]byte(s.fields + shapeSeparator + strings.Join(s.methods, shapeSeparator)))
}
