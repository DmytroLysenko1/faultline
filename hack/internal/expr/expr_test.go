package expr

import (
	"go/ast"
	"go/types"
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/load/loadtest"
)

func valueOf(t *testing.T, pkg load.Package, name string) ast.Expr {
	t.Helper()
	var found ast.Expr
	ast.Inspect(pkg.Files[0], func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if ok && spec.Names[0].Name == name {
			found = spec.Values[0]
		}
		return found == nil
	})
	if found == nil {
		t.Fatalf("no variable %q", name)
	}
	return found
}

func TestIsBoolMeansABoolValueNotAConstant(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "a comparison",
			args: "flag",
			want: true,
		},
		{
			name: "a constant true",
			args: "constant",
			want: false,
		},
		{
			name: "an int",
			args: "number",
			want: false,
		},
		{
			name: "an error",
			args: "failure",
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsBool(pkg.Info, valueOf(t, pkg, tt.args)); got != tt.want {
				t.Errorf("IsBool = %v, want %v", got, tt.want)
			}
		})
	}
	if IsBool(pkg.Info, &ast.Ident{
		Name: "unknown",
	}) {
		t.Error("IsBool on an untyped node = true")
	}
}

func TestIsError(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	tests := []struct {
		name string
		args ast.Expr
		want bool
	}{
		{
			name: "errors.New result",
			args: valueOf(t, pkg, "failure"),
			want: true,
		},
		{
			name: "a parenthesised error",
			args: valueOf(t, pkg, "paren"),
			want: true,
		},
		{
			name: "a bool",
			args: valueOf(t, pkg, "flag"),
			want: false,
		},
		{
			name: "an untyped node",
			args: &ast.Ident{
				Name: "unknown",
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsError(pkg.Info, tt.args); got != tt.want {
				t.Errorf("IsError = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsErrorType(t *testing.T) {
	tests := []struct {
		name string
		args types.Type
		want bool
	}{
		{
			name: "error",
			args: types.Universe.Lookup("error").Type(),
			want: true,
		},
		{
			name: "string",
			args: types.Typ[types.String],
			want: false,
		},
		{
			name: "nil type",
			args: nil,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsErrorType(tt.args); got != tt.want {
				t.Errorf("IsErrorType = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNameOf(t *testing.T) {
	plain := ast.NewIdent("plain")
	selector := &ast.SelectorExpr{
		X:   ast.NewIdent("pkg"),
		Sel: ast.NewIdent("Sel"),
	}
	tests := []struct {
		name string
		args ast.Expr
		want *ast.Ident
	}{
		{
			name: "identifier",
			args: plain,
			want: plain,
		},
		{
			name: "selector gives the selected name",
			args: selector,
			want: selector.Sel,
		},
		{
			name: "parentheses are looked through",
			args: &ast.ParenExpr{
				X: &ast.ParenExpr{
					X: plain,
				},
			},
			want: plain,
		},
		{
			name: "a call has no name",
			args: &ast.CallExpr{
				Fun: plain,
			},
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NameOf(tt.args); got != tt.want {
				t.Errorf("NameOf = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestElementValue(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	pair, ok := valueOf(t, pkg, "pairs").(*ast.CompositeLit)
	if !ok {
		t.Fatal("pairs is not a composite literal")
	}
	list, ok := valueOf(t, pkg, "names").(*ast.CompositeLit)
	if !ok {
		t.Fatal("names is not a composite literal")
	}
	keyed := pair.Elts[0].(*ast.KeyValueExpr)
	if got := ElementValue(keyed); got != keyed.Value {
		t.Errorf("keyed element value = %v, want the value side", got)
	}
	if got := ElementValue(list.Elts[0]); got != list.Elts[0] {
		t.Errorf("plain element value = %v, want the element itself", got)
	}
}
