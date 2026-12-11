package typesx

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/load/loadtest"
)

func usedIdentifier(t *testing.T, pkg load.Package, name string) *ast.Ident {
	t.Helper()
	var found *ast.Ident
	ast.Inspect(pkg.Files[0], func(node ast.Node) bool {
		identifier, ok := node.(*ast.Ident)
		if ok && found == nil && identifier.Name == name && pkg.Info.Uses[identifier] != nil {
			found = identifier
		}
		return found == nil
	})
	if found == nil {
		t.Fatalf("no used identifier %q", name)
	}
	return found
}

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

func TestResolveNamesThePackageOwnerAndFunction(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	tests := []struct {
		name     string
		args     string
		want     Symbol
		wantOkay bool
	}{
		{
			name: "a package function",
			args: "Exit",
			want: Symbol{
				Package: "os",
				Name:    "Exit",
			},
			wantOkay: true,
		},
		{
			name: "a pointer receiver method",
			args: "Go",
			want: Symbol{
				Package: "sync",
				Owner:   "WaitGroup",
				Name:    "Go",
			},
			wantOkay: true,
		},
		{
			name: "a value receiver method",
			args: "ByValue",
			want: Symbol{
				Package: "testdata",
				Owner:   "T",
				Name:    "ByValue",
			},
			wantOkay: true,
		},
		{
			name: "a pointer method of the local type",
			args: "ByPointer",
			want: Symbol{
				Package: "testdata",
				Owner:   "T",
				Name:    "ByPointer",
			},
			wantOkay: true,
		},
		{
			name: "an instantiated generic resolves to its origin",
			args: "Generic",
			want: Symbol{
				Package: "testdata",
				Name:    "Generic",
			},
			wantOkay: true,
		},
		{
			name: "a variable is not a function",
			args: "number",
		},
		{
			name: "a builtin has no package",
			args: "len",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := Resolve(pkg.Info, usedIdentifier(t, pkg, tt.args))
			if ok != tt.wantOkay {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOkay)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFuncOfAndKey(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go")
	function, ok := FuncOf(pkg.Info, usedIdentifier(t, pkg, "Go"))
	if !ok {
		t.Fatal("FuncOf did not resolve Go")
	}
	if diff := cmp.Diff("(*sync.WaitGroup).Go", Key(function)); diff != "" {
		t.Errorf("key mismatch (-want +got):\n%s", diff)
	}
	if _, ok := FuncOf(pkg.Info, usedIdentifier(t, pkg, "number")); ok {
		t.Error("FuncOf resolved a variable")
	}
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

func TestReceiverNameNamesTheBaseTypeOfAMethod(t *testing.T) {
	type want struct {
		name  string
		found bool
	}
	tests := []struct {
		name   string
		source string
		want   want
	}{
		{
			name:   "plain function",
			source: "func f() {}",
			want:   want{},
		},
		{
			name:   "value receiver",
			source: "func (s shape) f() {}",
			want: want{
				name:  "shape",
				found: true,
			},
		},
		{
			name:   "pointer receiver",
			source: "func (s *shape) f() {}",
			want: want{
				name:  "shape",
				found: true,
			},
		},
		{
			name:   "generic pointer receiver",
			source: "func (s *box[T]) f() {}",
			want: want{
				name:  "box",
				found: true,
			},
		},
		{
			name:   "unnamed receiver",
			source: "func (shape) f() {}",
			want: want{
				name:  "shape",
				found: true,
			},
		},
		{
			name:   "empty receiver list",
			source: "",
			want:   want{},
		},
		{
			name:   "receiver that is no name",
			source: "func (s *[]int) f() {}",
			want:   want{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, found := ReceiverName(declaredFunction(t, tt.source))
			if diff := cmp.Diff(tt.want, want{
				name:  name,
				found: found,
			}, cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("ReceiverName mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func declaredFunction(t *testing.T, source string) *ast.FuncDecl {
	t.Helper()
	if source == "" {
		return &ast.FuncDecl{
			Recv: &ast.FieldList{},
			Name: ast.NewIdent("f"),
		}
	}
	file, err := parser.ParseFile(token.NewFileSet(), "p.go", "package p\n"+source, 0)
	if err != nil {
		t.Fatalf("parse %q: %v", source, err)
	}
	function, ok := file.Decls[0].(*ast.FuncDecl)
	if !ok {
		t.Fatalf("no function in %q", source)
	}
	return function
}
