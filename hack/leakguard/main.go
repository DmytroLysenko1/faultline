package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/types"
	"io"
	"os"
	"path"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	goleakName = "goleak"
	verifyMain = "VerifyTestMain"
	testMain   = "TestMain"
)

var errUsage = errors.New("usage: leakguard [-allow f] <root>")

type directory struct {
	spawnAt string
	guarded bool
}

type options struct {
	allow *allowfile.Flags
	root  string
}

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return allowfile.Tool{
		Name:  allowfile.LeakGuard,
		Flags: parsed.allow,
		Measure: func(allowed allowfile.Entries) (allowfile.Measurement, error) {
			packages, err := load.Load(ctx, load.Options{
				Root:     parsed.root,
				Patterns: []string{load.EveryPackage},
				Tests:    true,
			})
			if err != nil {
				return allowfile.Measurement{}, err
			}
			return allowfile.Measurement{
				Counts: unguarded(measure(scan(packages)), allowed),
			}, nil
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("leakguard", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<dir> <count> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("leakguard flags: %w", err)
	}
	if !allow.Named && set.NArg() != 1 {
		return options{}, errUsage
	}
	return options{
		allow: allow,
		root:  set.Arg(0),
	}, nil
}

func measure(directories map[string]*directory) map[string]int {
	measured := map[string]int{}
	for dir, current := range directories {
		if current.spawnAt != "" && !current.guarded {
			measured[dir+" spawns-at "+current.spawnAt] = 1
		}
	}
	return measured
}

func unguarded(measured map[string]int, allowed allowfile.Entries) map[string]int {
	byDir := map[string]int{}
	for key := range measured {
		dir, _, _ := strings.Cut(key, " ")
		if _, ok := allowed[dir]; ok {
			byDir[dir] = 1
			continue
		}
		byDir[key] = 1
	}
	return byDir
}

func scan(packages []load.Package) map[string]*directory {
	directories := map[string]*directory{}
	for index := range packages {
		scanPackage(&packages[index], directories)
	}
	return directories
}

func scanPackage(pkg *load.Package, directories map[string]*directory) {
	for index, file := range pkg.Files {
		name := pkg.Names[index]
		current := directoryOf(directories, path.Dir(name))
		if repopath.TestFile(name) {
			current.guarded = current.guarded || verifiesMain(pkg.Info, file)
			continue
		}
		current.noteSpawn(pkg, name, file)
	}
}

func (d *directory) noteSpawn(pkg *load.Package, name string, file *ast.File) {
	site := symbols.FirstSpawn(pkg.Info, file)
	if site == nil || d.spawnAt != "" {
		return
	}
	d.spawnAt = name + ":" + strconv.Itoa(pkg.Fset.Position(site.Pos()).Line)
}

func directoryOf(directories map[string]*directory, dir string) *directory {
	current, ok := directories[dir]
	if !ok {
		current = &directory{}
		directories[dir] = current
	}
	return current
}

func verifiesMain(info *types.Info, file *ast.File) bool {
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if ok && isTestMain(function) && callsVerify(info, function.Body) {
			return true
		}
	}
	return false
}

func isTestMain(function *ast.FuncDecl) bool {
	return function.Recv == nil && function.Name.Name == testMain && function.Body != nil
}

func callsVerify(info *types.Info, body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if ok && verifyCall(info, selector) {
			found = true
		}
		return !found
	})
	return found
}

func verifyCall(info *types.Info, selector *ast.SelectorExpr) bool {
	if selector.Sel.Name != verifyMain {
		return false
	}
	return symbols.LeakVerify().Uses(info, selector.Sel) || untypedGoleak(info, selector)
}

func untypedGoleak(info *types.Info, selector *ast.SelectorExpr) bool {
	identifier, ok := selector.X.(*ast.Ident)
	return ok && identifier.Name == goleakName && info.Uses[selector.Sel] == nil
}
