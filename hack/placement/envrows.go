package main

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
)

const (
	envTablePackage = "/pkg/testkit/envtabletest"
	envRowType      = "Row"
	envRowName      = "Name"
	cmdPattern      = "./cmd/..."
	typeJoint       = "."
	currentDir      = "."
)

type envRead struct {
	file string
	line int
	name string
}

type binaryTable struct {
	rows  map[string]bool
	reads []envRead
}

type envScan struct {
	root     string
	rowType  string
	binaries map[string]*binaryTable
}

type taint map[*types.Func]map[int]bool

func envRowFindings(ctx context.Context, root string) ([]string, error) {
	module, err := load.Module(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	packages, err := binaryPackages(ctx, root)
	if err != nil {
		return nil, err
	}
	scan := envScan{
		root:     root,
		rowType:  module + envTablePackage + typeJoint + envRowType,
		binaries: map[string]*binaryTable{},
	}
	for index := range packages {
		scan.addPackage(&packages[index])
	}
	return scan.findings()
}

func binaryPackages(ctx context.Context, root string) ([]load.Package, error) {
	packages, err := load.Load(ctx, load.Options{
		Root:     root,
		Patterns: []string{cmdPattern},
		Tests:    true,
	})
	if errors.Is(err, load.ErrNoPackages) {
		return nil, nil
	}
	return packages, err
}

type sourceFiles struct {
	files []*ast.File
	names []string
}

func (s *envScan) addPackage(pkg *load.Package) {
	var sources sourceFiles
	for index, file := range pkg.Files {
		s.addFile(pkg, &sources, pkg.Names[index], file)
	}
	if len(sources.files) > 0 {
		table, _ := s.binaryOf(sources.names[0])
		table.reads = append(table.reads, readsOf(pkg, sources)...)
	}
}

func (s *envScan) addFile(pkg *load.Package, sources *sourceFiles, name string, file *ast.File) {
	table, ok := s.binaryOf(name)
	switch {
	case !ok:
	case repopath.TestFile(name):
		s.addTestFile(table, pkg.Info, file)
	case file.Name.Name == mainPackage:
		sources.files = append(sources.files, file)
		sources.names = append(sources.names, name)
	}
}

func binaryDir(name string) (string, bool) {
	rest, inCmd := repopath.CutCmd(name)
	binary := path.Dir(rest)
	if !inCmd || binary == currentDir || path.Dir(binary) != currentDir {
		return "", false
	}
	return path.Join(repopath.CmdDir, binary), true
}

func (s *envScan) binaryOf(name string) (*binaryTable, bool) {
	key, inBinary := binaryDir(name)
	if !inBinary {
		return nil, false
	}
	if s.binaries[key] == nil {
		s.binaries[key] = &binaryTable{
			rows: map[string]bool{},
		}
	}
	return s.binaries[key], true
}

func (s *envScan) addTestFile(table *binaryTable, info *types.Info, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		if literal, ok := node.(*ast.CompositeLit); ok {
			s.addRow(table, info, literal)
		}
		return true
	})
}

func (s *envScan) addRow(table *binaryTable, info *types.Info, literal *ast.CompositeLit) {
	if types.TypeString(info.TypeOf(literal), nil) != s.rowType {
		return
	}
	name, ok := constantString(info, rowNameExpression(literal))
	if ok {
		table.rows[name] = true
	}
}

func rowNameExpression(literal *ast.CompositeLit) ast.Expr {
	if len(literal.Elts) == 0 {
		return nil
	}
	if _, keyed := literal.Elts[0].(*ast.KeyValueExpr); !keyed {
		return literal.Elts[0]
	}
	for _, element := range literal.Elts {
		if value, ok := keyedValue(element, envRowName); ok {
			return value
		}
	}
	return nil
}

func keyedValue(element ast.Expr, name string) (ast.Expr, bool) {
	keyed, ok := element.(*ast.KeyValueExpr)
	if !ok || !isField(keyed.Key, name) {
		return nil, false
	}
	return keyed.Value, true
}

func isField(key ast.Expr, name string) bool {
	identifier, ok := key.(*ast.Ident)
	return ok && identifier.Name == name
}

func constantString(info *types.Info, expression ast.Expr) (string, bool) {
	value := info.Types[expression].Value
	if value == nil || value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(value), true
}

func envName(info *types.Info, expression ast.Expr) (string, bool) {
	name, ok := constantString(info, expression)
	return name, ok && envaccepted.Name(name)
}

func readsOf(pkg *load.Package, sources sourceFiles) []envRead {
	readers := taintOf(pkg.Info, sources.files)
	var reads []envRead
	for index, file := range sources.files {
		for _, call := range callsIn(file) {
			reads = append(reads, readers.namedReads(pkg, sources.names[index], call)...)
		}
	}
	return reads
}

func (t taint) namedReads(pkg *load.Package, file string, call *ast.CallExpr) []envRead {
	var reads []envRead
	for _, argument := range t.readerArguments(pkg.Info, call) {
		name, ok := envName(pkg.Info, call.Args[argument])
		if ok {
			reads = append(reads, envRead{
				file: file,
				line: pkg.Fset.Position(call.Pos()).Line,
				name: name,
			})
		}
	}
	return reads
}

func callsIn(node ast.Node) []*ast.CallExpr {
	var calls []*ast.CallExpr
	ast.Inspect(node, func(child ast.Node) bool {
		if call, ok := child.(*ast.CallExpr); ok {
			calls = append(calls, call)
		}
		return true
	})
	return calls
}

func taintOf(info *types.Info, files []*ast.File) taint {
	readers := taint{}
	for readers.grow(info, files) {
	}
	return readers
}

func (t taint) grow(info *types.Info, files []*ast.File) bool {
	grew := false
	for _, file := range files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			grew = ok && t.growFunction(info, function) || grew
		}
	}
	return grew
}

func (t taint) growFunction(info *types.Info, declaration *ast.FuncDecl) bool {
	function, ok := info.Defs[declaration.Name].(*types.Func)
	if !ok || declaration.Body == nil {
		return false
	}
	grew := false
	for _, call := range callsIn(declaration.Body) {
		grew = t.markCall(info, function, call) || grew
	}
	return grew
}

func (t taint) markCall(info *types.Info, function *types.Func, call *ast.CallExpr) bool {
	grew := false
	for _, argument := range t.readerArguments(info, call) {
		grew = t.mark(info, function, call.Args[argument]) || grew
	}
	return grew
}

func (t taint) mark(info *types.Info, function *types.Func, argument ast.Expr) bool {
	identifier, ok := ast.Unparen(argument).(*ast.Ident)
	if !ok {
		return false
	}
	index, isParameter := parameterIndex(function, info.Uses[identifier])
	if !isParameter || t[function][index] {
		return false
	}
	if t[function] == nil {
		t[function] = map[int]bool{}
	}
	t[function][index] = true
	return true
}

func parameterIndex(function *types.Func, object types.Object) (int, bool) {
	parameters := function.Signature().Params()
	for index := range parameters.Len() {
		if parameters.At(index) == object {
			return index, true
		}
	}
	return 0, false
}

func (t taint) readerArguments(info *types.Info, call *ast.CallExpr) []int {
	identifier := expr.NameOf(call.Fun)
	if identifier == nil || len(call.Args) == 0 {
		return nil
	}
	function, isFunction := info.Uses[identifier].(*types.Func)
	if !isFunction {
		return lookupArguments(info.TypeOf(call.Fun))
	}
	if symbols.EnvReads().Uses(info, identifier) {
		return []int{0}
	}
	return slices.DeleteFunc(slices.Sorted(maps.Keys(t[function.Origin()])), func(index int) bool {
		return index >= len(call.Args)
	})
}

func lookupArguments(callee types.Type) []int {
	if callee == nil || !types.Identical(callee.Underlying(), lookupSignature()) {
		return nil
	}
	return []int{0}
}

func lookupSignature() *types.Signature {
	text := types.NewParam(token.NoPos, nil, "", types.Typ[types.String])
	found := types.NewParam(token.NoPos, nil, "", types.Typ[types.Bool])
	return types.NewSignatureType(nil, nil, nil, types.NewTuple(text), types.NewTuple(text, found), false)
}

func (s *envScan) findings() ([]string, error) {
	var lines []string
	for _, binary := range slices.Sorted(maps.Keys(s.binaries)) {
		found, err := s.binaryFindings(binary, s.binaries[binary])
		if err != nil {
			return nil, err
		}
		lines = append(lines, found...)
	}
	return lines, nil
}

func (s *envScan) binaryFindings(binary string, table *binaryTable) ([]string, error) {
	acceptedPath := path.Join(binary, envaccepted.File)
	accepted, listed, err := s.accepted(acceptedPath)
	if err != nil {
		return nil, err
	}
	if !listed && len(table.rows) == 0 {
		return nil, nil
	}
	var lines []string
	for _, read := range table.unlisted(accepted) {
		lines = append(lines, read.finding(binary))
	}
	return lines, nil
}

func (t *binaryTable) unlisted(accepted []string) []envRead {
	return slices.DeleteFunc(slices.Clone(t.reads), func(read envRead) bool {
		return t.rows[read.name] || slices.Contains(accepted, read.name)
	})
}

func (r envRead) finding(binary string) string {
	return finding(kindEnvUnlisted, binary, r.name) + locationMark + r.file + lineMark + strconv.Itoa(r.line)
}

func (s *envScan) accepted(relative string) ([]string, bool, error) {
	content, err := os.ReadFile(filepath.Clean(filepath.Join(s.root, relative)))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	names, err := envaccepted.Parse(string(content))
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", relative, err)
	}
	return names, true, nil
}

func binariesMode(ctx context.Context, parsed *options, stdout, stderr io.Writer) int {
	return report.Run(stderr, stderr, func() (report.Verdict, error) {
		files, err := load.PackageFiles(ctx, parsed.root)
		if err != nil {
			return report.Verdict{}, err
		}
		return report.Verdict{}, printLines(stdout, binaryDirs(files))
	})
}

func binaryDirs(files map[string]string) []string {
	dirs := lo.Uniq(lo.FilterMap(slices.Collect(maps.Keys(files)), func(name string, _ int) (string, bool) {
		dir, inBinary := binaryDir(name)
		return dir, inBinary && files[name] == mainPackage
	}))
	slices.Sort(dirs)
	return dirs
}
