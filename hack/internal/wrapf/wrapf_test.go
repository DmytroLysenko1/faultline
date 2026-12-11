package wrapf

import (
	"go/ast"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/load/loadtest"
)

func callIn(t *testing.T, pkg load.Package, function string) *ast.CallExpr {
	t.Helper()
	var call *ast.CallExpr
	for _, declared := range pkg.Files[0].Decls {
		decl, ok := declared.(*ast.FuncDecl)
		if !ok || decl.Name.Name != function {
			continue
		}
		ast.Inspect(decl, func(node ast.Node) bool {
			if typed, isCall := node.(*ast.CallExpr); isCall && call == nil {
				call = typed
			}
			return call == nil
		})
	}
	if call == nil {
		t.Fatalf("no call in %q", function)
	}
	return call
}

func names(expressions []ast.Expr) []string {
	var result []string
	for _, expression := range expressions {
		if identifier, ok := expression.(*ast.Ident); ok {
			result = append(result, identifier.Name)
		}
	}
	return result
}

func TestWrappedAndPrintedSplitTheArgumentsByVerb(t *testing.T) {
	type want struct {
		wrapped []string
		printed []string
	}
	tests := []struct {
		name string
		args string
		want want
	}{
		{
			name: "one wrapped cause",
			args: "wrapOne",
			want: want{
				wrapped: []string{"err"},
			},
		},
		{
			name: "two wrapped causes",
			args: "wrapTwo",
			want: want{
				wrapped: []string{"first", "second"},
			},
		},
		{
			name: "wrapped and printed arguments are told apart",
			args: "mixed",
			want: want{
				wrapped: []string{"err"},
				printed: []string{"name", "count"},
			},
		},
		{
			name: "a doubled percent is not a verb",
			args: "percent",
			want: want{
				wrapped: []string{"err"},
				printed: []string{"count"},
			},
		},
		{
			name: "flags width and precision belong to the verb",
			args: "flags",
			want: want{
				wrapped: []string{"err"},
				printed: []string{"width", "ratio"},
			},
		},
		{
			name: "more verbs than arguments selects only what exists",
			args: "fewer",
			want: want{
				wrapped: []string{"err"},
			},
		},
		{
			name: "a trailing percent is not a verb",
			args: "trailing",
			want: want{},
		},
		{
			name: "a non-constant format is unknown",
			args: "variable",
			want: want{},
		},
		{
			name: "a named constant format is read",
			args: "constant",
			want: want{
				wrapped: []string{"err"},
			},
		},
		{
			name: "a format without verbs",
			args: "bare",
			want: want{},
		},
		{
			name: "a non-string constant format is unknown",
			args: "notFormat",
			want: want{},
		},
	}
	pkg := loadtest.Fixture(t, "testdata/p.go")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			call := callIn(t, pkg, tt.args)
			got := want{
				wrapped: names(Wrapped(pkg.Info, call)),
				printed: names(Printed(pkg.Info, call)),
			}
			if diff := cmp.Diff(tt.want, got, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWrappedOnACallWithoutArguments(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	call := &ast.CallExpr{
		Fun: ast.NewIdent("f"),
	}
	if got := Wrapped(pkg.Info, call); got != nil {
		t.Errorf("Wrapped = %v, want nil", got)
	}
	if got := Printed(pkg.Info, call); got != nil {
		t.Errorf("Printed = %v, want nil", got)
	}
}

func TestPiecesCutsAtSeparatorsAndParentheses(t *testing.T) {
	tests := []struct {
		name string
		args string
		want []string
	}{
		{
			name: "every separator kind",
			args: "a: b, c; d - e (f)",
			want: []string{"a", "b", "c", "d", "e ", "f"},
		},
		{
			name: "a verb stays inside its piece",
			args: "x %w: y, z %d tail (p) q",
			want: []string{"x %w", "y", "z %d tail ", "p", " q"},
		},
		{
			name: "spaces inside a piece are kept",
			args: "  a   b  ; c",
			want: []string{"  a   b  ", "c"},
		},
		{
			name: "a hyphen without spaces does not cut",
			args: "well-known: x",
			want: []string{"well-known", "x"},
		},
		{
			name: "empty",
			args: "",
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, Pieces(tt.args), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestProseListsTheTextAroundVerbsThenTheSqueezedVerblessText(t *testing.T) {
	tests := []struct {
		name string
		args string
		want []string
	}{
		{
			name: "no verbs gives the pieces and their squeezed copy",
			args: "a: b, c; d - e (f)",
			want: []string{"a", "b", "c", "d", "e ", "f", "a", "b", "c", "d", "e", "f"},
		},
		{
			name: "the text around a verb is split and the verbless text is joined",
			args: "x %w: y, z %d tail (p) q",
			want: []string{"x ", "y", "z ", " tail ", "p", " q", "x", "y", "z tail", "p", "q"},
		},
		{
			name: "a doubled percent splits the text like a verb",
			args: "100%% sure: ok",
			want: []string{"100", " sure", "ok", "100 sure", "ok"},
		},
		{
			name: "whitespace runs are squeezed in the second half only",
			args: "  a   b  ; c",
			want: []string{"  a   b  ", "c", "a b", "c"},
		},
		{
			name: "a verb alone leaves nothing",
			args: "%w",
			want: nil,
		},
		{
			name: "flags belong to the verb",
			args: "k: %+5d - u",
			want: []string{"k", "u", "k", "u"},
		},
		{
			name: "a trailing percent is dropped",
			args: "t%",
			want: []string{"t", "t"},
		},
		{
			name: "empty",
			args: "",
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, Prose(tt.args), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
