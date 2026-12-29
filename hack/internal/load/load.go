package load

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"

	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
)

const loadMode = packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes |
	packages.NeedTypesInfo | packages.NeedImports | packages.NeedDeps

const (
	moduleFile   = "go.mod"
	modulePrefix = "module "
	EveryPackage = "./..."
	targetOS     = "GOOS=linux"
	targetArch   = "GOARCH=amd64"

	compiledImporter = "gc"
	sourceImporter   = "source"
)

var (
	ErrNoPackages = errors.New("no packages loaded")
	ErrNoModule   = errors.New("go.mod has no module line")
)

type Package struct {
	Path  string
	Dir   string
	Fset  *token.FileSet
	Files []*ast.File
	Names []string
	Info  *types.Info
}

type Options struct {
	Root     string
	Patterns []string
	Tests    bool
}

type Skip func(relative string, entry fs.DirEntry) bool

func Load(ctx context.Context, options Options) ([]Package, error) {
	root, err := filepath.Abs(options.Root)
	if err != nil {
		return nil, err
	}
	options.Root = root
	if _, statErr := os.Stat(filepath.Join(root, moduleFile)); statErr == nil {
		return loadModule(ctx, options)
	}
	return loadLoose(ctx, options)
}

func Relative(root, path string) string {
	relative, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(relative)
}

func Module(root string) (string, error) {
	content, err := os.ReadFile(filepath.Clean(filepath.Join(root, moduleFile)))
	if err != nil {
		return "", err
	}
	module, err := ModulePath(content)
	if err != nil {
		return "", fmt.Errorf("%s: %w", root, err)
	}
	return module, nil
}

func ModulePath(goMod []byte) (string, error) {
	for line := range strings.SplitSeq(string(goMod), "\n") {
		if module, ok := strings.CutPrefix(line, modulePrefix); ok {
			return strings.TrimSpace(module), nil
		}
	}
	return "", ErrNoModule
}

func GoFiles(root string, tests bool, skip Skip) ([]string, error) {
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("go files under %s: %w", root, err)
	}
	walk := goFileWalk{
		root:  absolute,
		tests: tests,
		skip:  skip,
	}
	walkErr := filepath.WalkDir(absolute, walk.visit)
	slices.Sort(walk.files)
	return walk.files, walkErr
}

type goFileWalk struct {
	root  string
	tests bool
	skip  Skip
	files []string
}

func (w *goFileWalk) visit(path string, entry fs.DirEntry, err error) error {
	if err != nil {
		return err
	}
	relative := Relative(w.root, path)
	if entry.IsDir() {
		return w.enter(path, relative, entry)
	}
	if w.wanted(path, relative, entry) {
		w.files = append(w.files, relative)
	}
	return nil
}

func (w *goFileWalk) enter(path, relative string, entry fs.DirEntry) error {
	hidden := repopath.InTestdata(relative) || strings.HasPrefix(entry.Name(), ".")
	if path != w.root && (hidden || w.skip(relative, entry)) {
		return filepath.SkipDir
	}
	return nil
}

func (w *goFileWalk) wanted(path, relative string, entry fs.DirEntry) bool {
	if !repopath.GoFile(path) || w.skip(relative, entry) {
		return false
	}
	return w.tests || !repopath.TestFile(path)
}

func Generated(relative string, file *ast.File) bool {
	return repopath.GeneratedPath(relative) || ast.IsGenerated(file)
}

func Nothing(string, fs.DirEntry) bool {
	return false
}

func loadModule(ctx context.Context, options Options) ([]Package, error) {
	config := targetConfig(ctx, options.Root, loadMode)
	config.Tests = options.Tests
	loaded, err := packages.Load(config, options.Patterns...)
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", options.Root, err)
	}
	var result []Package
	seen := map[string]bool{}
	for _, pkg := range loaded {
		if converted, ok := convert(options.Root, pkg, seen); ok {
			result = append(result, converted)
		}
	}
	if len(result) == 0 {
		return nil, ErrNoPackages
	}
	return result, nil
}

func convert(root string, pkg *packages.Package, seen map[string]bool) (Package, bool) {
	if pkg.TypesInfo == nil || len(pkg.Syntax) == 0 {
		return Package{}, false
	}
	converted := Package{
		Path: pkg.PkgPath,
		Fset: pkg.Fset,
		Info: pkg.TypesInfo,
	}
	for _, file := range pkg.Syntax {
		converted.adopt(root, file, seen)
	}
	if len(converted.Files) == 0 {
		return Package{}, false
	}
	converted.Dir = filepath.Dir(filepath.Join(root, converted.Names[0]))
	return converted, true
}

func (p *Package) adopt(root string, file *ast.File, seen map[string]bool) {
	name := Relative(root, p.Fset.File(file.Pos()).Name())
	if seen[name] || !repopath.GoFile(name) {
		return
	}
	seen[name] = true
	p.Files = append(p.Files, file)
	p.Names = append(p.Names, name)
}

func loadLoose(ctx context.Context, options Options) ([]Package, error) {
	files, err := GoFiles(options.Root, options.Tests, Nothing)
	if err != nil {
		return nil, err
	}
	return Loose(ctx, options.Root, files)
}

func Loose(ctx context.Context, root string, relatives []string) ([]Package, error) {
	byDir := byDirectory(root, relatives)
	fset := token.NewFileSet()
	var result []Package
	for _, dir := range slices.Sorted(maps.Keys(byDir)) {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		pkg, checkErr := checkDir(fset, root, dir, byDir[dir])
		if checkErr != nil {
			return nil, checkErr
		}
		result = append(result, pkg)
	}
	return result, nil
}

func byDirectory(root string, relatives []string) map[string][]string {
	byDir := map[string][]string{}
	for _, relative := range relatives {
		path := filepath.Join(root, relative)
		byDir[filepath.Dir(path)] = append(byDir[filepath.Dir(path)], path)
	}
	return byDir
}

func checkDir(fset *token.FileSet, root, dir string, paths []string) (Package, error) {
	pkg := Package{
		Path: Relative(root, dir),
		Dir:  dir,
		Fset: fset,
	}
	for _, path := range paths {
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			return Package{}, err
		}
		pkg.Files = append(pkg.Files, file)
		pkg.Names = append(pkg.Names, Relative(root, path))
	}
	pkg.Info = &types.Info{
		Types:      map[ast.Expr]types.TypeAndValue{},
		Defs:       map[*ast.Ident]types.Object{},
		Uses:       map[*ast.Ident]types.Object{},
		Selections: map[*ast.SelectorExpr]*types.Selection{},
	}
	config := types.Config{
		Importer: importerFor(fset, pkg.Files),
		Error:    func(error) {},
	}
	_, _ = config.Check(pkg.Path, fset, pkg.Files, pkg.Info)
	return pkg, nil
}

func importerFor(fset *token.FileSet, files []*ast.File) types.Importer {
	compiled := importer.ForCompiler(fset, compiledImporter, nil)
	if importsEvery(compiled, files) {
		return compiled
	}
	return importer.ForCompiler(fset, sourceImporter, nil)
}

func importsEvery(compiled types.Importer, files []*ast.File) bool {
	for _, file := range files {
		if !importsAll(compiled, file.Imports) {
			return false
		}
	}
	return true
}

func importsAll(compiled types.Importer, specs []*ast.ImportSpec) bool {
	return !slices.ContainsFunc(specs, func(spec *ast.ImportSpec) bool {
		path, err := strconv.Unquote(spec.Path.Value)
		if err == nil {
			_, err = compiled.Import(path)
		}
		return err != nil
	})
}

func Absolute(root string) (string, error) {
	return filepath.Abs(root)
}

func PackageFiles(ctx context.Context, root string) (map[string]string, error) {
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	config := targetConfig(ctx, absolute, packages.NeedName|packages.NeedFiles)
	listed, err := packages.Load(config, EveryPackage)
	if err != nil {
		return nil, fmt.Errorf("list packages in %s: %w", absolute, err)
	}
	files := map[string]string{}
	for _, pkg := range listed {
		for _, name := range pkg.GoFiles {
			files[Relative(absolute, name)] = pkg.Name
		}
	}
	return files, nil
}

func targetConfig(ctx context.Context, root string, mode packages.LoadMode) *packages.Config {
	return &packages.Config{
		Context: ctx,
		Mode:    mode,
		Dir:     root,
		Env:     append(os.Environ(), targetOS, targetArch),
	}
}

func PatternsAfterRoot(positional []string) []string {
	if len(positional) > 1 {
		return positional[1:]
	}
	return []string{EveryPackage}
}
