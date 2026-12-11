package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
)

const (
	testSuffix        = "_test.go"
	cmdPrefix         = "cmd/"
	pkgPrefix         = "pkg/"
	moduleSeparator   = "/"
	placeSeparator    = ":"
	ruleNameText      = `^(Validate|Valid|Check|Verify|Require|Ensure)([A-Z_]|$)`
	compositeNameText = `^([Vv]alidate|[Cc]heck|[Nn]ew)([A-Z_]|$)`
	contextPackage    = "context"
	contextName       = "Context"
	cmdCallsRule      = "cmd-calls-rule"
	callerReapplies   = "caller-reapplies"
	ownerNeverApplies = "owner-never-applies"
	findingFormat     = "%s %s owner=%s"
)

type ruleUse struct {
	inside  []string
	outside []string
	fromCmd []string
}

type recorder struct {
	module    string
	rule      *regexp.Regexp
	composite *regexp.Regexp
	uses      map[*types.Func]*ruleUse
}

type sourceFile struct {
	pkg  *load.Package
	name string
}

func newRecorder(module string) *recorder {
	return &recorder{
		module:    module,
		rule:      regexp.MustCompile(ruleNameText),
		composite: regexp.MustCompile(compositeNameText),
		uses:      map[*types.Func]*ruleUse{},
	}
}

func (r *recorder) sites() []string {
	var lines []string
	for function, seen := range r.uses {
		for _, place := range seen.outside {
			lines = append(lines, symbolName(function)+" "+place)
		}
	}
	return lines
}

func (r *recorder) findings() map[string]int {
	counts := map[string]int{}
	for function, seen := range r.uses {
		r.addFindings(counts, function, seen)
	}
	return counts
}

func (r *recorder) addFindings(counts map[string]int, function *types.Func, seen *ruleUse) {
	name := symbolName(function)
	owner := strings.TrimPrefix(function.Pkg().Path(), r.module+moduleSeparator)
	if len(seen.fromCmd) > 0 {
		counts[fmt.Sprintf(findingFormat, cmdCallsRule, name, owner)] = len(seen.fromCmd)
	}
	outside := slices.DeleteFunc(slices.Clone(seen.outside), func(place string) bool {
		return slices.Contains(seen.fromCmd, place)
	})
	if kind := seen.kind(outside, owner); kind != "" {
		counts[fmt.Sprintf(findingFormat, kind, name, owner)] = len(outside)
	}
}

func (u *ruleUse) kind(outside []string, owner string) string {
	switch {
	case len(outside) == 0:
		return ""
	case len(u.inside) > 0:
		return callerReapplies
	case !strings.HasPrefix(owner, pkgPrefix):
		return ownerNeverApplies
	}
	return ""
}

func (u *ruleUse) add(place string, inside, fromCmd bool) {
	if inside {
		u.inside = append(u.inside, place)
		return
	}
	u.outside = append(u.outside, place)
	if fromCmd {
		u.fromCmd = append(u.fromCmd, place)
	}
}

func symbolName(function *types.Func) string {
	symbol := symbols.SymbolOf(function)
	parts := []string{function.Pkg().Name(), symbol.Owner, symbol.Name}
	return strings.Join(slices.DeleteFunc(parts, isEmpty), ".")
}

func isEmpty(part string) bool {
	return part == ""
}

func (r *recorder) record(pkg *load.Package) {
	for index, file := range pkg.Files {
		name := pkg.Names[index]
		if !strings.HasSuffix(name, testSuffix) {
			r.recordFile(sourceFile{
				pkg:  pkg,
				name: name,
			}, file)
		}
	}
}

func (r *recorder) recordFile(source sourceFile, file *ast.File) {
	delegated := delegator{
		pkg:       source.pkg,
		composite: r.composite,
	}.rules(file)
	ast.Inspect(file, func(node ast.Node) bool {
		if identifier, ok := node.(*ast.Ident); ok {
			r.note(source, identifier, delegated)
		}
		return true
	})
}

func (r *recorder) note(source sourceFile, identifier *ast.Ident, delegated delegation) {
	function, ok := r.ruleSymbol(source.pkg.Info, identifier)
	if !ok {
		return
	}
	fromCmd := strings.HasPrefix(source.name, cmdPrefix)
	inside := function.Pkg().Path() == source.pkg.Path
	if delegated[identifier] && !fromCmd && !inside {
		return
	}
	line := strconv.Itoa(source.pkg.Fset.Position(identifier.Pos()).Line)
	r.use(function).add(source.name+placeSeparator+line, inside, fromCmd)
}

func (r *recorder) use(function *types.Func) *ruleUse {
	if r.uses[function] == nil {
		r.uses[function] = &ruleUse{}
	}
	return r.uses[function]
}

func (r *recorder) ruleSymbol(info *types.Info, identifier *ast.Ident) (*types.Func, bool) {
	function, ok := info.Uses[identifier].(*types.Func)
	if !ok || !r.ruleName(function) || !ruleShape(function.Signature()) {
		return nil, false
	}
	return function.Origin(), true
}

func (r *recorder) ruleName(function *types.Func) bool {
	return function.Pkg() != nil && function.Exported() && r.rule.MatchString(function.Name()) &&
		strings.HasPrefix(function.Pkg().Path(), r.module+moduleSeparator)
}

func ruleShape(signature *types.Signature) bool {
	if signature.Recv() != nil && types.IsInterface(signature.Recv().Type()) {
		return false
	}
	return !takesContext(signature) && returnsVerdict(signature)
}

func takesContext(signature *types.Signature) bool {
	if signature.Params().Len() == 0 {
		return false
	}
	named, ok := signature.Params().At(0).Type().(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == contextPackage && named.Obj().Name() == contextName
}

func returnsVerdict(signature *types.Signature) bool {
	results := signature.Results()
	if results.Len() == 0 {
		return false
	}
	last := results.At(results.Len() - 1).Type()
	return expr.IsErrorType(last) || results.Len() == 1 && types.Identical(last, types.Typ[types.Bool])
}
