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
	"os"
	"path"
	"slices"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/repopath"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	doneMethod = "Done"
)

var errUsage = errors.New("usage: sleeps [-allow f] <root>")

type scanner struct {
	info    *types.Info
	bubbles bool
}

type options struct {
	allow   *allowfile.Flags
	bubbles bool
	root    string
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
		Name:  allowfile.Sleep,
		Flags: parsed.allow,
		Measure: func(allowfile.Entries) (allowfile.Measurement, error) {
			packages, err := load.Load(ctx, load.Options{
				Root:     parsed.root,
				Patterns: []string{load.EveryPackage},
				Tests:    true,
			})
			if err != nil {
				return allowfile.Measurement{}, err
			}
			return allowfile.Measurement{
				Counts: measure(packages, parsed.bubbles),
			}, nil
		},
	}.Run(stdout, stderr)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("sleeps", flag.ContinueOnError)
	set.SetOutput(stderr)
	allow := allowfile.Register(set, "<file> <count> — <reason>")
	bubbles := set.Bool("bubbles", false, "also count waits inside synctest bubbles")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("sleeps flags: %w", err)
	}
	if !allow.Named && set.NArg() != 1 {
		return options{}, errUsage
	}
	return options{
		allow:   allow,
		bubbles: *bubbles,
		root:    set.Arg(0),
	}, nil
}

func inScope(relative string) bool {
	return repopath.TestFile(relative) || repopath.Harness(path.Dir(relative))
}

func measure(packages []load.Package, bubbles bool) map[string]int {
	counts := map[string]int{}
	for _, pkg := range packages {
		work := scanner{
			info:    pkg.Info,
			bubbles: bubbles,
		}
		work.count(&pkg, counts)
	}
	return counts
}

func (s scanner) count(pkg *load.Package, counts map[string]int) {
	for index, file := range pkg.Files {
		if !inScope(pkg.Names[index]) {
			continue
		}
		if waits := s.waits(file); waits > 0 {
			counts[pkg.Names[index]] = waits
		}
	}
}

func (s scanner) waits(file *ast.File) int {
	var faked []span
	if !s.bubbles {
		faked = s.fakedRanges(file)
	}
	waits := 0
	ast.Inspect(file, func(node ast.Node) bool {
		if node != nil && !insideAny(node.Pos(), faked) {
			waits += s.nodeWaits(node)
		}
		return true
	})
	return waits
}

func (s scanner) nodeWaits(node ast.Node) int {
	switch typed := node.(type) {
	case *ast.Ident:
		return s.realWait(typed)
	case *ast.FuncDecl:
		return s.contextWaits(typed.Body)
	case *ast.FuncLit:
		return s.contextWaits(typed.Body)
	}
	return 0
}

func (s scanner) realWait(identifier *ast.Ident) int {
	if symbols.TimeWaits().Uses(s.info, identifier) {
		return 1
	}
	return 0
}

func (s scanner) contextWaits(body *ast.BlockStmt) int {
	if body == nil {
		return 0
	}
	deadlines := s.deadlineContexts(body)
	waits := 0
	for object := range s.receivedDone(body) {
		if deadlines[object] {
			waits++
		}
	}
	return waits
}

func (s scanner) deadlineContexts(body *ast.BlockStmt) map[types.Object]bool {
	objects := map[types.Object]bool{}
	ast.Inspect(body, func(node ast.Node) bool {
		if _, nested := node.(*ast.FuncLit); nested {
			return false
		}
		if identifier, ok := s.deadlineTarget(node); ok {
			objects[s.objectOf(identifier)] = true
		}
		return true
	})
	return objects
}

func (s scanner) deadlineTarget(node ast.Node) (*ast.Ident, bool) {
	assign, call, ok := singleCall(node)
	if !ok || !s.contextDeadline(call) {
		return nil, false
	}
	identifier, isIdent := assign.Lhs[0].(*ast.Ident)
	return identifier, isIdent
}

func singleCall(node ast.Node) (*ast.AssignStmt, *ast.CallExpr, bool) {
	assign, ok := node.(*ast.AssignStmt)
	if !ok || len(assign.Rhs) != 1 || len(assign.Lhs) == 0 {
		return nil, nil, false
	}
	call, isCall := assign.Rhs[0].(*ast.CallExpr)
	return assign, call, isCall
}

func (s scanner) contextDeadline(call *ast.CallExpr) bool {
	selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	return ok && symbols.Deadlines().Uses(s.info, selector.Sel)
}

func (s scanner) receivedDone(body *ast.BlockStmt) map[types.Object]bool {
	objects := map[types.Object]bool{}
	ast.Inspect(body, func(node ast.Node) bool {
		if identifier, ok := doneReceiver(node); ok {
			objects[s.objectOf(identifier)] = true
		}
		return true
	})
	return objects
}

func receivedCall(node ast.Node) (*ast.CallExpr, bool) {
	unary, ok := node.(*ast.UnaryExpr)
	if !ok || unary.Op != token.ARROW {
		return nil, false
	}
	call, isCall := ast.Unparen(unary.X).(*ast.CallExpr)
	return call, isCall
}

func doneReceiver(node ast.Node) (*ast.Ident, bool) {
	call, ok := receivedCall(node)
	if !ok {
		return nil, false
	}
	selector, isSelector := call.Fun.(*ast.SelectorExpr)
	if !isSelector || selector.Sel.Name != doneMethod {
		return nil, false
	}
	identifier, isIdent := ast.Unparen(selector.X).(*ast.Ident)
	return identifier, isIdent
}

func (s scanner) objectOf(identifier *ast.Ident) types.Object {
	if object := s.info.Defs[identifier]; object != nil {
		return object
	}
	return s.info.Uses[identifier]
}

type span struct {
	from token.Pos
	to   token.Pos
}

func (s scanner) fakedRanges(file *ast.File) []span {
	var spans []span
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := s.bubbleCall(node); ok {
			spans = append(spans, literalSpans(call)...)
		}
		return true
	})
	return spans
}

func (s scanner) bubbleCall(node ast.Node) (*ast.CallExpr, bool) {
	call, ok := node.(*ast.CallExpr)
	if !ok {
		return nil, false
	}
	selector, isSelector := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	return call, isSelector && symbols.Bubble().Uses(s.info, selector.Sel)
}

func literalSpans(call *ast.CallExpr) []span {
	var spans []span
	for _, argument := range call.Args {
		if literal, isLiteral := argument.(*ast.FuncLit); isLiteral {
			spans = append(spans, span{
				from: literal.Pos(),
				to:   literal.End(),
			})
		}
	}
	return spans
}

func insideAny(position token.Pos, spans []span) bool {
	return slices.ContainsFunc(spans, func(each span) bool {
		return position >= each.from && position < each.to
	})
}
