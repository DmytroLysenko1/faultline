package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"os"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

var (
	errUsage  = errors.New("usage: cmdbranch [-allow f] <root>")
	errNoFile = errors.New("no cmd/ file scanned")
)

type unit struct {
	file string
	name string
	body ast.Node
}

type counter struct {
	info     *types.Info
	consumed map[ast.Expr]bool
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
		Name:  allowfile.CmdBranches,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			counts, err := check(ctx, parsed)
			return allowfile.Measurement{
				Counts: counts,
			}, err
		},
	}.Run(stdout, stderr)
}

func check(ctx context.Context, parsed options) (map[string]int, error) {
	packages, err := cmdPackages(ctx, parsed.root)
	if err != nil {
		return nil, err
	}
	counts, scanned := measure(packages)
	if scanned == 0 {
		return nil, errNoFile
	}
	return counts, nil
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("cmdbranch", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<file> <unit> <count> — <reason>")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("cmdbranch flags: %w", err)
	}
	if !allow.Named && set.NArg() != 1 {
		return options{}, errUsage
	}
	return options{
		allow: allow,
		root:  set.Arg(0),
	}, nil
}

func cmdPackages(ctx context.Context, root string) ([]load.Package, error) {
	loaded, err := load.Load(ctx, load.Options{
		Root:     root,
		Patterns: []string{"./cmd/..."},
	})
	if err != nil && !errors.Is(err, load.ErrNoPackages) {
		return nil, err
	}
	extra, err := looseCmdFiles(ctx, root, loaded)
	return append(loaded, extra...), err
}

func looseCmdFiles(ctx context.Context, root string, loaded []load.Package) ([]load.Package, error) {
	files, err := load.GoFiles(root, false, outsideCmd)
	if err != nil {
		return nil, err
	}
	absolute, err := load.Absolute(root)
	if err != nil {
		return nil, err
	}
	return load.Loose(ctx, absolute, unloadedCmdFiles(files, loaded))
}

func unloadedCmdFiles(files []string, loaded []load.Package) []string {
	seen := map[string]bool{}
	for _, pkg := range loaded {
		for _, name := range pkg.Names {
			seen[name] = true
		}
	}
	return slices.DeleteFunc(files, func(name string) bool {
		return seen[name] || !repopath.InCmd(name)
	})
}

func outsideCmd(relative string, entry fs.DirEntry) bool {
	return entry.IsDir() && relative != repopath.CmdDir && !repopath.InCmd(relative)
}

func measure(packages []load.Package) (map[string]int, int) {
	counts := map[string]int{}
	scanned := 0
	for index := range packages {
		scanned += measurePackage(&packages[index], counts)
	}
	return counts, scanned
}

func measurePackage(pkg *load.Package, counts map[string]int) int {
	scanned := 0
	for index, file := range pkg.Files {
		name := pkg.Names[index]
		if !repopath.InCmd(name) || repopath.TestFile(name) {
			continue
		}
		scanned++
		countUnits(pkg.Info, name, file, counts)
	}
	return scanned
}

func countUnits(info *types.Info, name string, file *ast.File, counts map[string]int) {
	for _, each := range units(name, file) {
		work := counter{
			info:     info,
			consumed: map[ast.Expr]bool{},
		}
		if decisions := work.walk(each.body); decisions > 0 {
			counts[each.file+" "+each.name] += decisions
		}
	}
}

func units(name string, file *ast.File) []unit {
	var result []unit
	for _, declaration := range file.Decls {
		switch typed := declaration.(type) {
		case *ast.FuncDecl:
			result = append(result, unit{
				file: name,
				name: functionName(typed),
				body: typed,
			})
		case *ast.GenDecl:
			result = append(result, valueUnits(name, typed)...)
		}
	}
	return result
}

func valueUnits(name string, declaration *ast.GenDecl) []unit {
	var result []unit
	for _, spec := range declaration.Specs {
		value, ok := spec.(*ast.ValueSpec)
		if !ok || len(value.Values) == 0 {
			continue
		}
		result = append(result, unit{
			file: name,
			name: value.Names[0].Name,
			body: value,
		})
	}
	return result
}

func functionName(function *ast.FuncDecl) string {
	owner, ok := symbols.ReceiverName(function)
	if !ok {
		return function.Name.Name
	}
	return owner + "." + function.Name.Name
}

func (c counter) walk(body ast.Node) int {
	decisions := 0
	ast.Inspect(body, func(node ast.Node) bool {
		decisions += c.weigh(node)
		return true
	})
	return decisions
}

func (c counter) weigh(node ast.Node) int {
	switch typed := node.(type) {
	case ast.Stmt:
		return c.statementWeight(typed)
	case ast.Expr:
		return c.expressionWeight(typed)
	}
	return 0
}

func (c counter) statementWeight(statement ast.Stmt) int {
	switch typed := statement.(type) {
	case *ast.IfStmt:
		return c.ifWeight(typed)
	case *ast.ReturnStmt:
		return c.boolCalls(typed.Results)
	case *ast.RangeStmt, *ast.GoStmt:
		return 1
	}
	return c.loopOrClauseWeight(statement)
}

func (c counter) loopOrClauseWeight(statement ast.Stmt) int {
	switch typed := statement.(type) {
	case *ast.ForStmt:
		c.consume(typed.Cond)
		return 1
	case *ast.CaseClause:
		c.consume(typed.List...)
		return presence(len(typed.List))
	case *ast.CommClause:
		return boolCount(typed.Comm != nil)
	}
	return 0
}

func (c counter) expressionWeight(expression ast.Expr) int {
	switch typed := expression.(type) {
	case *ast.Ident:
		return boolCount(symbols.Spawns().Uses(c.info, typed))
	case *ast.CallExpr:
		return c.choiceCall(typed)
	case *ast.IndexExpr:
		return c.mapDispatch(typed)
	}
	return c.booleanWeight(expression)
}

func presence(count int) int {
	return min(count, 1)
}

func boolCount(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (c counter) consume(expressions ...ast.Expr) {
	for _, expression := range expressions {
		if expression != nil {
			c.consumed[ast.Unparen(expression)] = true
		}
	}
}

func (c counter) booleanWeight(expression ast.Expr) int {
	if !c.booleanOperator(expression) {
		return 0
	}
	weight := boolCount(!c.consumed[expression])
	c.consumeOperands(expression)
	return weight
}

func (c counter) booleanOperator(expression ast.Expr) bool {
	switch typed := expression.(type) {
	case *ast.BinaryExpr:
		return comparison(typed.Op) && expr.IsBool(c.info, typed)
	case *ast.UnaryExpr:
		return typed.Op == token.NOT && expr.IsBool(c.info, typed)
	}
	return false
}

func (c counter) consumeOperands(expression ast.Expr) {
	switch typed := expression.(type) {
	case *ast.BinaryExpr:
		c.consume(typed.X, typed.Y)
	case *ast.UnaryExpr:
		c.consume(typed.X)
	}
}

func comparison(op token.Token) bool {
	switch op {
	case token.LAND, token.LOR, token.EQL, token.NEQ, token.LSS, token.GTR, token.LEQ, token.GEQ:
		return true
	default:
		return false
	}
}

func (c counter) ifWeight(statement *ast.IfStmt) int {
	c.consume(statement.Cond)
	if c.classified(statement.Cond) || c.errorLeaf(statement) {
		return 0
	}
	return 1
}

func (c counter) classified(condition ast.Expr) bool {
	return symbols.Classification().UsedIn(c.info, condition)
}

func (c counter) errorLeaf(statement *ast.IfStmt) bool {
	if statement.Else != nil || len(statement.Body.List) == 0 || !c.errorCheck(statement.Cond) {
		return false
	}
	return !slices.ContainsFunc(statement.Body.List, c.notLeaf)
}

func (c counter) errorCheck(condition ast.Expr) bool {
	binary, ok := ast.Unparen(condition).(*ast.BinaryExpr)
	return ok && binary.Op == token.NEQ && isNil(binary.Y) && expr.IsError(c.info, binary.X)
}

func (c counter) notLeaf(statement ast.Stmt) bool {
	switch typed := statement.(type) {
	case *ast.ReturnStmt:
		return !c.returnsError(typed)
	case *ast.ExprStmt:
		return !c.exits(typed.X)
	}
	return true
}

func (c counter) returnsError(statement *ast.ReturnStmt) bool {
	return slices.ContainsFunc(statement.Results, func(result ast.Expr) bool {
		return expr.IsError(c.info, result)
	})
}

func (c counter) exits(expression ast.Expr) bool {
	call, ok := expression.(*ast.CallExpr)
	if !ok {
		return false
	}
	identifier := expr.NameOf(call.Fun)
	return identifier != nil && symbols.Exit().Uses(c.info, identifier)
}

func isNil(expression ast.Expr) bool {
	identifier, ok := ast.Unparen(expression).(*ast.Ident)
	return ok && identifier.Name == "nil"
}

func (c counter) boolCalls(results []ast.Expr) int {
	weight := 0
	for _, result := range results {
		_, isCall := ast.Unparen(result).(*ast.CallExpr)
		weight += boolCount(isCall && expr.IsBool(c.info, result))
	}
	return weight
}

func (c counter) choiceCall(call *ast.CallExpr) int {
	identifier := expr.NameOf(call.Fun)
	if identifier == nil {
		return 0
	}
	if builtin, isBuiltin := c.info.Uses[identifier].(*types.Builtin); isBuiltin {
		return boolCount(symbols.ChoiceBuiltins().Has(symbols.Symbol{
			Name: builtin.Name(),
		}))
	}
	symbol, ok := symbols.Resolve(c.info, identifier)
	return boolCount(ok && symbols.ChoiceCalls().Has(symbol))
}

func (c counter) mapDispatch(index *ast.IndexExpr) int {
	typ := c.info.TypeOf(index.X)
	if typ == nil {
		return 0
	}
	_, isMap := typ.Underlying().(*types.Map)
	return boolCount(isMap)
}
