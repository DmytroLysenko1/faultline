package main

import (
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const allPackages = "./..."

var errUsage = errors.New("usage: ssot [-allow f] <root> [patterns...]")

type source struct {
	pkg  *load.Package
	file *ast.File
	name string
}

type rule func(sources []source, measured map[string]int)

type options struct {
	allow    *allowfile.Flags
	helpers  bool
	root     string
	patterns []string
}

func (s source) owner(declaration ast.Decl) string {
	return path.Dir(s.name) + "." + declarationName(declaration)
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	if parsed.helpers {
		return printHelpers(parsed, stdout, stderr)
	}
	return allowfile.Tool{
		Name:  allowfile.SSOT,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			sources, err := sourcesOf(parsed)
			if err != nil {
				return allowfile.Measurement{}, err
			}
			return allowfile.Measurement{
				Counts: measure(sources),
			}, nil
		},
	}.Run(stdout, stderr)
}

func printHelpers(parsed options, stdout, stderr io.Writer) int {
	return report.Run(stdout, stderr, func() (report.Verdict, error) {
		sources, err := sourcesOf(parsed)
		return report.Verdict{
			Failing: helperLines(sources),
		}, err
	})
}

func sourcesOf(parsed options) ([]source, error) {
	packages, err := load.Load(load.Options{
		Root:     parsed.root,
		Patterns: parsed.patterns,
	})
	if err != nil {
		return nil, fmt.Errorf("ssot load %s: %w", parsed.root, err)
	}
	return productionSources(packages), nil
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("ssot", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<rule> <sites…> <count> — <reason>")
	helpers := set.Bool("helpers", false, "print helper pairs from different packages that share most callees, not a gate")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("ssot flags: %w", err)
	}
	if !allow.Named && set.NArg() < 1 {
		return options{}, errUsage
	}
	return options{
		allow:    allow,
		helpers:  *helpers,
		root:     set.Arg(0),
		patterns: patternsOf(set.Args()),
	}, nil
}

func patternsOf(positional []string) []string {
	if len(positional) > 1 {
		return positional[1:]
	}
	return []string{allPackages}
}

func helperLines(sources []source) []string {
	measured := map[string]int{}
	helperTwins(sources, measured)
	return slices.Collect(maps.Keys(measured))
}

func measure(sources []source) map[string]int {
	measured := map[string]int{}
	for _, check := range []rule{variantTables, packageGlobals, pathTwice, copiedTexts, borrowedPorts} {
		check(sources, measured)
	}
	return measured
}

func productionSources(packages []load.Package) []source {
	sources := make([]source, 0, len(packages))
	for index := range packages {
		sources = append(sources, packageSources(&packages[index])...)
	}
	return sources
}

func packageSources(pkg *load.Package) []source {
	var sources []source
	for index, file := range pkg.Files {
		if !load.Generated(pkg.Names[index], file) {
			sources = append(sources, source{
				pkg:  pkg,
				file: file,
				name: pkg.Names[index],
			})
		}
	}
	return sources
}

func (s source) functions() []*ast.FuncDecl {
	functions := make([]*ast.FuncDecl, 0, len(s.file.Decls))
	for _, declaration := range s.file.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Body != nil {
			functions = append(functions, function)
		}
	}
	return functions
}

func (s source) generals() []*ast.GenDecl {
	generals := make([]*ast.GenDecl, 0, len(s.file.Decls))
	for _, declaration := range s.file.Decls {
		if general, ok := declaration.(*ast.GenDecl); ok {
			generals = append(generals, general)
		}
	}
	return generals
}

func declarationName(declaration ast.Decl) string {
	switch typed := declaration.(type) {
	case *ast.FuncDecl:
		return receiverPrefix(typed) + typed.Name.Name
	case *ast.GenDecl:
		return specNames(typed)
	}
	return ""
}

func receiverPrefix(function *ast.FuncDecl) string {
	name, ok := symbols.ReceiverName(function)
	if !ok {
		return ""
	}
	return name + "."
}

func specNames(declaration *ast.GenDecl) string {
	names := make([]string, 0, len(declaration.Specs))
	for _, spec := range declaration.Specs {
		names = append(names, specNamesOf(spec)...)
	}
	return strings.Join(names, ",")
}

func specNamesOf(spec ast.Spec) []string {
	switch typed := spec.(type) {
	case *ast.ValueSpec:
		names := make([]string, 0, len(typed.Names))
		for _, name := range typed.Names {
			names = append(names, name.Name)
		}
		return names
	case *ast.TypeSpec:
		return []string{typed.Name.Name}
	}
	return nil
}
