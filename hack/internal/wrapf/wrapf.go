package wrapf

import (
	"go/ast"
	"go/constant"
	"go/types"
	"strings"
)

const (
	wrapVerb       = 'w'
	verbStart      = '%'
	verbFlags      = "+-# 0123456789.*"
	causeSeparator = ": "
	listSeparator  = ", "
	clauseBreak    = "; "
	dashBreak      = " - "
	pieceBreak     = "\x00"
	pieceBreakRune = '\x00'
	openParen      = '('
	closeParen     = ')'
)

func Wrapped(info *types.Info, call *ast.CallExpr) []ast.Expr {
	return argumentsWhere(info, call, true)
}

func Printed(info *types.Info, call *ast.CallExpr) []ast.Expr {
	return argumentsWhere(info, call, false)
}

func argumentsWhere(info *types.Info, call *ast.CallExpr, wrapped bool) []ast.Expr {
	format, ok := formatOf(info, call)
	if !ok {
		return nil
	}
	var selected []ast.Expr
	for position, wraps := range verbs(format) {
		argument := position + 1
		if wraps == wrapped && argument < len(call.Args) {
			selected = append(selected, call.Args[argument])
		}
	}
	return selected
}

func formatOf(info *types.Info, call *ast.CallExpr) (string, bool) {
	if len(call.Args) == 0 {
		return "", false
	}
	format, ok := info.Types[call.Args[0]]
	if !ok || format.Value == nil || format.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(format.Value), true
}

func verbs(format string) []bool {
	var found []bool
	for index := strings.IndexByte(format, verbStart); index >= 0; index = nextVerb(format, index) {
		end := verbEnd(format, index+1)
		if end < len(format) && format[end] != verbStart {
			found = append(found, format[end] == wrapVerb)
		}
	}
	return found
}

func nextVerb(format string, index int) int {
	start := verbEnd(format, index+1) + 1
	if start >= len(format) {
		return -1
	}
	next := strings.IndexByte(format[start:], verbStart)
	if next < 0 {
		return -1
	}
	return start + next
}

func verbEnd(format string, start int) int {
	for end := start; end < len(format); end++ {
		if strings.IndexByte(verbFlags, format[end]) < 0 {
			return end
		}
	}
	return len(format)
}

func Prose(format string) []string {
	var segments []string
	var verbless strings.Builder
	start := 0
	for index := 0; index < len(format); index++ {
		if format[index] != verbStart {
			continue
		}
		segments = append(segments, Pieces(format[start:index])...)
		verbless.WriteString(format[start:index])
		index = verbEnd(format, index+1)
		start = min(index+1, len(format))
	}
	verbless.WriteString(format[start:])
	segments = append(segments, Pieces(format[start:])...)
	return append(segments, squeezed(Pieces(verbless.String()))...)
}

func squeezed(pieces []string) []string {
	for index, piece := range pieces {
		pieces[index] = strings.Join(strings.Fields(piece), " ")
	}
	return pieces
}

func Pieces(text string) []string {
	return strings.FieldsFunc(pieceSeparators().Replace(text), func(r rune) bool {
		return r == pieceBreakRune || r == openParen || r == closeParen
	})
}

func pieceSeparators() *strings.Replacer {
	return strings.NewReplacer(
		causeSeparator, pieceBreak,
		listSeparator, pieceBreak,
		clauseBreak, pieceBreak,
		dashBreak, pieceBreak,
	)
}
