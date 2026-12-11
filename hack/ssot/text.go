package main

import (
	"go/ast"
	"go/constant"
	"go/types"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/expr"
	"github.com/DmytroLysenko1/faultline/hack/internal/symbols"
	"github.com/DmytroLysenko1/faultline/hack/internal/wrapf"
)

const (
	textRule      = "text"
	minTextWords  = 3
	minTextLength = 16
	lineBreak     = "\n"
)

type textOwners map[string]map[string]bool

func copiedTexts(sources []source, measured map[string]int) {
	owners := textOwners{}
	for _, src := range sources {
		owners.collect(src)
	}
	for text, packages := range owners {
		if len(packages) > 1 {
			measured[textKey(text, packages)] = len(packages)
		}
	}
}

func textKey(text string, packages map[string]bool) string {
	return textRule + " " + strconv.Quote(text) + " " + strings.Join(slices.Sorted(maps.Keys(packages)), " ")
}

func (o textOwners) collect(src source) {
	ast.Inspect(src.file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			o.add(src.pkg.Path, errorTexts(src.pkg.Info, call))
		}
		return true
	})
}

func (o textOwners) add(pkg string, texts []string) {
	for _, text := range texts {
		if o[text] == nil {
			o[text] = map[string]bool{}
		}
		o[text][pkg] = true
	}
}

func errorTexts(info *types.Info, call *ast.CallExpr) []string {
	identifier := expr.NameOf(call.Fun)
	if identifier == nil || len(call.Args) == 0 {
		return nil
	}
	format, ok := constantString(info, call.Args[0])
	if !ok {
		return nil
	}
	return prose(textSegments(info, identifier, format))
}

func textSegments(info *types.Info, identifier *ast.Ident, format string) []string {
	if symbols.ErrorNew().Uses(info, identifier) {
		return wrapf.Pieces(format)
	}
	if symbols.ErrorWrap().Uses(info, identifier) {
		return wrapf.Prose(format)
	}
	return nil
}

func constantString(info *types.Info, expression ast.Expr) (string, bool) {
	typed, ok := info.Types[expression]
	if !ok || typed.Value == nil || typed.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(typed.Value), true
}

func prose(segments []string) []string {
	var texts []string
	for _, segment := range segments {
		text := strings.TrimSpace(segment)
		if isProse(text) {
			texts = append(texts, text)
		}
	}
	return texts
}

func isProse(text string) bool {
	words := strings.Fields(text)
	singleLine := !strings.Contains(text, lineBreak) && strings.Join(words, " ") == text
	return singleLine && len(text) >= minTextLength && len(words) >= minTextWords
}
