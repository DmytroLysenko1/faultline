package main

import (
	"go/ast"
	"go/types"
	"path"
	"slices"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	helperRule       = "helper"
	minSharedCallees = 4
	sharedPercent    = 80
	wholePercent     = 100
)

type helper struct {
	owner   string
	dir     string
	callees map[string]bool
}

func helperTwins(sources []source, measured map[string]int) {
	helpers := helpersOf(sources)
	for index, first := range helpers {
		for _, second := range helpers[index+1:] {
			recordTwin(first, second, measured)
		}
	}
}

func helpersOf(sources []source) []helper {
	var helpers []helper
	for _, src := range sources {
		for _, function := range src.functions() {
			helpers = append(helpers, helper{
				owner:   src.owner(function),
				dir:     path.Dir(src.name),
				callees: calleesOf(src, function),
			})
		}
	}
	return helpers
}

func recordTwin(first, second helper, measured map[string]int) {
	count := twinCallees(first, second)
	if count == 0 {
		return
	}
	pair := []string{first.owner, second.owner}
	slices.Sort(pair)
	measured[helperRule+" "+strings.Join(pair, " ")] = count
}

func calleesOf(src source, function *ast.FuncDecl) map[string]bool {
	callees := map[string]bool{}
	ast.Inspect(function.Body, func(node ast.Node) bool {
		if callee, ok := plainCallee(src.pkg.Info, node); ok {
			callees[symbols.Key(callee)] = true
		}
		return true
	})
	return callees
}

func plainCallee(info *types.Info, node ast.Node) (*types.Func, bool) {
	call, ok := node.(*ast.CallExpr)
	if !ok {
		return nil, false
	}
	identifier := expr.NameOf(call.Fun)
	if identifier == nil {
		return nil, false
	}
	callee, isFunc := symbols.FuncOf(info, identifier)
	return callee, isFunc && !symbols.ErrorPlumbing().Has(symbols.SymbolOf(callee))
}

func twinCallees(first, second helper) int {
	if first.dir == second.dir {
		return 0
	}
	count := sharedKeys(first.callees, second.callees)
	smaller := min(len(first.callees), len(second.callees))
	if count < minSharedCallees || count*wholePercent < smaller*sharedPercent {
		return 0
	}
	return count
}

func sharedKeys(first, second map[string]bool) int {
	count := 0
	for callee := range first {
		if second[callee] {
			count++
		}
	}
	return count
}
