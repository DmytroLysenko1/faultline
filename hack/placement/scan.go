package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	rowInKey       = "row-in"
	envPrefix      = "env"
	mainFile       = "main.go"
	mainPackage    = "main"
	binaryDepth    = 2
	lineMark       = ":"
	literalMark    = "\t"
	nolintMark     = "nolint"
	testFileSuffix = "_test.go"
	cmdDir         = "cmd/"
	hackDir        = "hack/"
)

type packageInfo struct {
	dir     string
	lines   int
	files   map[string]int
	derived map[placementmap.Concern]string
}

type primitives map[string]bool

type tree struct {
	waits    primitives
	packages map[string]*packageInfo
	envNames map[string]bool
	literals []string
	envInCmd []string
}

func scan(root string) (*tree, error) {
	packages, err := load.Load(load.Options{
		Root:     root,
		Patterns: []string{"./..."},
	})
	if err != nil {
		return nil, err
	}
	scanned := &tree{
		waits:    waitPrimitives(packages),
		packages: map[string]*packageInfo{},
		envNames: map[string]bool{},
	}
	for _, pkg := range packages {
		scanned.addPackage(&pkg)
	}
	return scanned, nil
}

func (t *tree) addPackage(pkg *load.Package) {
	for index, file := range pkg.Files {
		name := pkg.Names[index]
		if skipped(name, file) {
			continue
		}
		info := t.packageOf(filepath.Dir(name))
		count := pkg.Fset.Position(file.End()).Line
		info.lines += count
		info.files[name] = count
		t.waits.deriveConcerns(pkg, name, file, info.derived)
		t.collectEnv(pkg.Fset, name, file)
		t.noteEnvInCmd(pkg, name, file)
	}
}

func placeOf(fset *token.FileSet, name string, position token.Pos) string {
	return name + lineMark + strconv.Itoa(fset.Position(position).Line)
}

func (t *tree) noteEnvInCmd(pkg *load.Package, name string, file *ast.File) {
	if placementmap.LayerOf(filepath.Dir(name)) != placementmap.LayerCmd {
		return
	}
	if binaryMain(name, file) {
		t.noteMainShape(pkg, name, file)
		return
	}
	t.noteEnvReads(pkg, name, file)
}

func (t *tree) noteMainShape(pkg *load.Package, name string, file *ast.File) {
	for _, reason := range mainShapeOf(pkg.Info, file) {
		t.envInCmd = append(t.envInCmd, mainShapeBroken+reason+locationMark+name)
	}
}

func (t *tree) noteEnvReads(pkg *load.Package, name string, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if ok && symbols.EnvReads().Uses(pkg.Info, identifier) {
			t.envInCmd = append(t.envInCmd, envOutsideMain+locationMark+placeOf(pkg.Fset, name, identifier.Pos()))
		}
		return true
	})
}

func binaryMain(name string, file *ast.File) bool {
	depth := len(strings.Split(filepath.ToSlash(filepath.Dir(name)), placementmap.PathSlash))
	return filepath.Base(name) == mainFile && file.Name.Name == mainPackage && depth == binaryDepth
}

func skipped(name string, file *ast.File) bool {
	return strings.HasSuffix(name, testFileSuffix) || load.Generated(name, file)
}

func (t *tree) packageOf(dir string) *packageInfo {
	info, ok := t.packages[dir]
	if !ok {
		info = &packageInfo{
			dir:     dir,
			files:   map[string]int{},
			derived: map[placementmap.Concern]string{},
		}
		t.packages[dir] = info
	}
	return info
}

type declarations struct {
	functions map[string]*ast.FuncDecl
	infos     map[string]*types.Info
}

func waitPrimitives(packages []load.Package) primitives {
	declared := declarations{
		functions: map[string]*ast.FuncDecl{},
		infos:     map[string]*types.Info{},
	}
	for _, pkg := range packages {
		declared.collectShared(&pkg)
	}
	waits := primitives{}
	for waits.grow(declared) {
	}
	return waits
}

func (p primitives) grow(declared declarations) bool {
	changed := false
	for key, function := range declared.functions {
		if !p[key] && p.waitsIn(declared.infos[key], function.Body) {
			p[key] = true
			changed = true
		}
	}
	return changed
}

func (d declarations) collectShared(pkg *load.Package) {
	for index, file := range pkg.Files {
		shared := placementmap.LayerOf(filepath.Dir(pkg.Names[index])) == placementmap.LayerShared
		if shared && !skipped(pkg.Names[index], file) {
			d.collect(pkg.Info, file)
		}
	}
}

func (d declarations) collect(info *types.Info, file *ast.File) {
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Body == nil {
			continue
		}
		d.add(info, function)
	}
}

func (d declarations) add(info *types.Info, function *ast.FuncDecl) {
	if object, isFunc := info.Defs[function.Name].(*types.Func); isFunc {
		d.functions[symbols.Key(object)] = function
		d.infos[symbols.Key(object)] = info
	}
}

func (p primitives) waits(info *types.Info, identifier *ast.Ident) bool {
	if symbols.Timers().Uses(info, identifier) {
		return true
	}
	function, ok := symbols.FuncOf(info, identifier)
	return ok && p[symbols.Key(function)]
}

func (p primitives) waitsIn(info *types.Info, body ast.Node) bool {
	found := false
	ast.Inspect(body, func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		found = found || ok && p.waits(info, identifier)
		return !found
	})
	return found
}

type concernNote func(kind placementmap.Concern, node ast.Node)

func (p primitives) deriveConcerns(pkg *load.Package, name string, file *ast.File, derived map[placementmap.Concern]string) {
	note := func(kind placementmap.Concern, node ast.Node) {
		if _, seen := derived[kind]; !seen {
			derived[kind] = placeOf(pkg.Fset, name, node.Pos())
		}
	}
	if site := symbols.FirstSpawn(pkg.Info, file); site != nil {
		note(concernSpawn, site)
	}
	ast.Inspect(file, func(node ast.Node) bool {
		p.deriveNode(pkg.Info, node, note)
		return true
	})
}

func (p primitives) deriveNode(info *types.Info, node ast.Node, note concernNote) {
	switch typed := node.(type) {
	case *ast.ForStmt:
		p.noteRetry(info, typed.Body, note)
	case *ast.RangeStmt:
		p.noteRetry(info, typed.Body, note)
	case *ast.Ident:
		p.deriveIdent(info, typed, note)
	}
}

func (p primitives) noteRetry(info *types.Info, body *ast.BlockStmt, note concernNote) {
	if p.waitsIn(info, body) {
		note(concernRetry, body)
	}
}

func (p primitives) deriveIdent(info *types.Info, identifier *ast.Ident, note concernNote) {
	switch {
	case p.waits(info, identifier):
		note(concernTimer, identifier)
	case symbols.Classification().Uses(info, identifier):
		note(concernClassification, identifier)
	case symbols.Exit().Uses(info, identifier):
		note(concernExit, identifier)
	case symbols.EnvReads().Uses(info, identifier):
		note(concernEnvRead, identifier)
	}
}

func (t *tree) collectEnv(fset *token.FileSet, relative string, file *ast.File) {
	if strings.HasPrefix(relative, cmdDir) {
		t.collectEnvNames(file)
		return
	}
	if strings.HasPrefix(relative, hackDir) {
		return
	}
	t.collectLiterals(fset, relative, file)
	t.collectNolint(fset, relative, file)
}

func (t *tree) collectLiterals(fset *token.FileSet, relative string, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		literal, ok := node.(*ast.BasicLit)
		if ok && literal.Kind == token.STRING {
			t.literals = append(t.literals, placeOf(fset, relative, literal.Pos())+literalMark+literal.Value)
		}
		return true
	})
}

func (t *tree) collectNolint(fset *token.FileSet, relative string, file *ast.File) {
	for _, group := range file.Comments {
		for _, comment := range group.List {
			t.addNolint(fset, relative, comment)
		}
	}
}

func (t *tree) addNolint(fset *token.FileSet, relative string, comment *ast.Comment) {
	if strings.Contains(comment.Text, nolintMark) {
		t.literals = append(t.literals, placeOf(fset, relative, comment.Pos())+literalMark+comment.Text)
	}
}

func (t *tree) collectEnvNames(file *ast.File) {
	for _, declaration := range file.Decls {
		if general, ok := declaration.(*ast.GenDecl); ok && general.Tok == token.CONST {
			t.addConstants(general)
		}
	}
}

func (t *tree) addConstants(general *ast.GenDecl) {
	for _, spec := range general.Specs {
		t.addEnvSpec(spec.(*ast.ValueSpec))
	}
}

func (t *tree) addEnvSpec(spec *ast.ValueSpec) {
	for index, name := range spec.Names {
		if index < len(spec.Values) && strings.HasPrefix(name.Name, envPrefix) {
			t.addEnvValue(spec.Values[index])
		}
	}
}

func (t *tree) addEnvValue(value ast.Expr) {
	literal, ok := value.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return
	}
	if text, err := strconv.Unquote(literal.Value); err == nil && text != "" {
		t.envNames[text] = true
	}
}
