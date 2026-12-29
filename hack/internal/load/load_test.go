package load

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	treeRoot  = "testdata/tree"
	modRoot   = "testdata/mod"
	looseRoot = "testdata/loose"

	foreignRoot = "testdata/foreign"
)

type origin string

const (
	fromCompiledData origin = "compiled data"
	fromSource       origin = "source"
)

type summary struct {
	Path  string
	Names []string
}

func summarize(packages []Package) []summary {
	result := make([]summary, 0, len(packages))
	for _, pkg := range packages {
		result = append(result, summary{
			Path:  pkg.Path,
			Names: pkg.Names,
		})
	}
	return result
}

func skipNames(names ...string) Skip {
	return func(relative string, _ fs.DirEntry) bool {
		return slices.Contains(names, relative)
	}
}

func TestGoFiles(t *testing.T) {
	type args struct {
		tests bool
		skip  Skip
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "test files are left out, hidden and testdata dirs never entered",
			args: args{
				skip: Nothing,
			},
			want: []string{"skip/k.go", "sub/s.go", "sub/skipme.go", "x.go"},
		},
		{
			name: "tests included",
			args: args{
				tests: true,
				skip:  Nothing,
			},
			want: []string{"skip/k.go", "sub/s.go", "sub/s_test.go", "sub/skipme.go", "x.go", "x_test.go"},
		},
		{
			name: "a skipped directory is not entered",
			args: args{
				skip: skipNames("skip"),
			},
			want: []string{"sub/s.go", "sub/skipme.go", "x.go"},
		},
		{
			name: "a skipped file is dropped",
			args: args{
				skip: skipNames("sub/skipme.go", "x.go"),
			},
			want: []string{"skip/k.go", "sub/s.go"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GoFiles(treeRoot, tt.args.tests, tt.args.skip)
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGoFilesDoesNotSkipTheRootItself(t *testing.T) {
	got, err := GoFiles(filepath.Join(treeRoot, "sub"), false, skipNames("."))
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if diff := cmp.Diff([]string{"s.go", "skipme.go"}, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestGoFilesOnAMissingRootIsAnError(t *testing.T) {
	_, err := GoFiles(filepath.Join(treeRoot, "missing"), false, Nothing)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestLoadModule(t *testing.T) {
	type args struct {
		patterns []string
		tests    bool
	}
	tests := []struct {
		name string
		args args
		want []summary
	}{
		{
			name: "without tests only the production files",
			args: args{
				patterns: []string{"./..."},
			},
			want: []summary{
				{
					Path:  "example.test/tiny/a",
					Names: []string{"a/a.go"},
				},
				{
					Path:  "example.test/tiny/b",
					Names: []string{"b/b.go"},
				},
			},
		},
		{
			name: "with tests each file is adopted once",
			args: args{
				patterns: []string{"./..."},
				tests:    true,
			},
			want: []summary{
				{
					Path:  "example.test/tiny/a",
					Names: []string{"a/a.go"},
				},
				{
					Path:  "example.test/tiny/b",
					Names: []string{"b/b.go"},
				},
				{
					Path:  "example.test/tiny/a",
					Names: []string{"a/a_test.go"},
				},
			},
		},
		{
			name: "a pattern narrows the set",
			args: args{
				patterns: []string{"./b"},
			},
			want: []summary{{
				Path:  "example.test/tiny/b",
				Names: []string{"b/b.go"},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Load(t.Context(), Options{
				Root:     modRoot,
				Patterns: tt.args.patterns,
				Tests:    tt.args.tests,
			})
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if diff := cmp.Diff(tt.want, summarize(got)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoadModuleFillsDirAndTypeInfo(t *testing.T) {
	got, err := Load(t.Context(), Options{
		Root:     modRoot,
		Patterns: []string{"./b"},
	})
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	root, err := Absolute(modRoot)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(filepath.Join(root, "b"), got[0].Dir); diff != "" {
		t.Errorf("dir mismatch (-want +got):\n%s", diff)
	}
	if len(got[0].Info.Defs) == 0 || len(got[0].Files) != 1 {
		t.Errorf("defs = %d, files = %d, want typed package with one file", len(got[0].Info.Defs), len(got[0].Files))
	}
}

func TestLoadModuleWithNoMatchIsAnError(t *testing.T) {
	_, err := Load(t.Context(), Options{
		Root:     modRoot,
		Patterns: []string{"./nothere"},
	})
	if !errors.Is(err, ErrNoPackages) {
		t.Fatalf("err = %v, want %v", err, ErrNoPackages)
	}
}

func TestLoadWithoutGoModIsLoose(t *testing.T) {
	tests := []struct {
		name  string
		tests bool
		want  []summary
	}{
		{
			name: "directories become packages named by relative path",
			want: []summary{
				{
					Path:  "p",
					Names: []string{"p/p.go"},
				},
				{
					Path:  "q",
					Names: []string{"q/q.go"},
				},
			},
		},
		{
			name:  "tests are folded into the package of their directory",
			tests: true,
			want: []summary{
				{
					Path:  "p",
					Names: []string{"p/p.go"},
				},
				{
					Path:  "q",
					Names: []string{"q/q.go", "q/q_test.go"},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Load(t.Context(), Options{
				Root:  looseRoot,
				Tests: tt.tests,
			})
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if diff := cmp.Diff(tt.want, summarize(got)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func originOf(pkg *types.Package) origin {
	fileScopes := pkg.Scope().NumChildren()
	if fileScopes > 0 {
		return fromSource
	}
	return fromCompiledData
}

func importedNames(pkg Package) map[string]origin {
	names := map[string]origin{}
	for identifier, object := range pkg.Info.Uses {
		owner := object.Pkg()
		if owner != nil && owner.Path() != pkg.Path {
			names[owner.Path()+"."+identifier.Name] = originOf(owner)
		}
	}
	return names
}

func assertImportedNames(t *testing.T, root string, files []string, want map[string]origin) {
	t.Helper()
	got, err := Loose(t.Context(), root, files)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if diff := cmp.Diff(want, importedNames(got[0])); diff != "" {
		t.Errorf("imported names mismatch (-want +got):\n%s", diff)
	}
}

func TestLooseResolvesEveryImportOfAFolder(t *testing.T) {
	tests := []struct {
		name  string
		root  string
		files []string
		want  map[string]origin
	}{
		{
			name:  "only the standard library",
			root:  looseRoot,
			files: []string{"p/p.go"},
			want: map[string]origin{
				"strings.ToLower": fromCompiledData,
			},
		},
		{
			name:  "only a module",
			root:  foreignRoot,
			files: []string{"only/only.go"},
			want: map[string]origin{
				"golang.org/x/sync/errgroup.Group": fromSource,
			},
		},
		{
			name:  "a module only in the second file",
			root:  foreignRoot,
			files: []string{"mixed/first.go", "mixed/second.go"},
			want: map[string]origin{
				"context.Background":                     fromSource,
				"golang.org/x/sync/errgroup.Group":       fromSource,
				"golang.org/x/sync/errgroup.WithContext": fromSource,
				"os.Exit":                                fromSource,
			},
		},
		{
			name:  "an import that does not exist leaves the others read from source",
			root:  foreignRoot,
			files: []string{"missing/missing.go"},
			want: map[string]origin{
				"os.Exit": fromSource,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertImportedNames(t, tt.root, tt.files, tt.want)
		})
	}
}

func TestLooseAsksEveryImportOfEveryFile(t *testing.T) {
	tests := []struct {
		name   string
		first  string
		second string
		want   map[string]origin
	}{
		{
			name:   "a module only in the first file",
			first:  "package app\n\nimport \"golang.org/x/sync/errgroup\"\n\nvar Start = errgroup.WithContext\n",
			second: "package app\n\nimport \"os\"\n\nvar Leave = os.Exit\n",
			want: map[string]origin{
				"golang.org/x/sync/errgroup.WithContext": fromSource,
				"os.Exit":                                fromSource,
			},
		},
		{
			name:   "a module before a standard import",
			first:  "package app\n\nimport \"strings\"\n\nvar Low = strings.ToLower\n",
			second: "package app\n\nimport (\n\t\"golang.org/x/sync/errgroup\"\n\t\"os\"\n)\n\nvar (\n\tStart = errgroup.WithContext\n\tLeave = os.Exit\n)\n",
			want: map[string]origin{
				"golang.org/x/sync/errgroup.WithContext": fromSource,
				"os.Exit":                                fromSource,
				"strings.ToLower":                        fromSource,
			},
		},
		{
			name:   "several files with several standard imports",
			first:  "package app\n\nimport (\n\t\"os\"\n\t\"strings\"\n)\n\nvar (\n\tLeave = os.Exit\n\tLow   = strings.ToLower\n)\n",
			second: "package app\n\nimport (\n\t\"context\"\n\t\"errors\"\n)\n\nvar (\n\tRoot = context.Background\n\tJoin = errors.Join\n)\n",
			want: map[string]origin{
				"context.Background": fromCompiledData,
				"errors.Join":        fromCompiledData,
				"os.Exit":            fromCompiledData,
				"strings.ToLower":    fromCompiledData,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			filetest.WriteAt(t, filepath.Join(root, "first.go"), []byte(tt.first))
			filetest.WriteAt(t, filepath.Join(root, "second.go"), []byte(tt.second))

			assertImportedNames(t, root, []string{"first.go", "second.go"}, tt.want)
		})
	}
}

func TestLooseOnAMissingFileFails(t *testing.T) {
	_, err := Loose(t.Context(), looseRoot, []string{"p/missing.go"})
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestLooseStopsOnACancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Loose(ctx, looseRoot, []string{"p/p.go"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want %v", err, context.Canceled)
	}
}

func TestModuleReadsTheModuleLine(t *testing.T) {
	tests := []struct {
		name    string
		root    string
		want    string
		wantErr error
	}{
		{
			name: "plain",
			root: modRoot,
			want: "example.test/tiny",
		},
		{
			name: "extra spaces are trimmed",
			root: "testdata/spaced",
			want: "example.test/spaced",
		},
		{
			name:    "no module line",
			root:    "testdata/nomodule",
			wantErr: ErrNoModule,
		},
		{
			name:    "no go.mod",
			root:    "testdata/tree",
			wantErr: fs.ErrNotExist,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Module(tt.root)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("module = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRelative(t *testing.T) {
	tests := []struct {
		name string
		root string
		path string
		want string
	}{
		{
			name: "inside the root",
			root: "/r",
			path: "/r/a/b.go",
			want: "a/b.go",
		},
		{
			name: "outside the root",
			root: "/r",
			path: "/x/y.go",
			want: "../x/y.go",
		},
		{
			name: "relative root with absolute path is returned as is",
			root: "r",
			path: "/x/y.go",
			want: "/x/y.go",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Relative(tt.root, tt.path); got != tt.want {
				t.Errorf("Relative(%q, %q) = %q, want %q", tt.root, tt.path, got, tt.want)
			}
		})
	}
}

func TestNothingSkipsNothing(t *testing.T) {
	if Nothing("anything", nil) {
		t.Error("Nothing skipped")
	}
}

func TestAbsolute(t *testing.T) {
	got, err := Absolute(".")
	if err != nil || !filepath.IsAbs(got) || !strings.HasSuffix(got, "load") {
		t.Errorf("Absolute(.) = %q, %v", got, err)
	}
}

func TestGeneratedIsOnePredicateForPathAndHeader(t *testing.T) {
	type args struct {
		relative string
		source   string
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "a file under a gen directory is generated",
			args: args{
				relative: "internal/gen/proto/x.go",
				source:   "package proto\n",
			},
			want: true,
		},
		{
			name: "a gen directory at the root is generated",
			args: args{
				relative: "gen/x.go",
				source:   "package gen\n",
			},
			want: true,
		},
		{
			name: "a protobuf file outside gen is generated",
			args: args{
				relative: "api/x.pb.go",
				source:   "package api\n",
			},
			want: true,
		},
		{
			name: "a stringer header outside gen is generated",
			args: args{
				relative: "internal/kind/kind_string.go",
				source:   "// Code generated by \"stringer -type=Kind\"; DO NOT EDIT.\n\npackage kind\n",
			},
			want: true,
		},
		{
			name: "a directory named like gen but longer is not generated",
			args: args{
				relative: "internal/generator/x.go",
				source:   "package generator\n",
			},
			want: false,
		},
		{
			name: "a plain file is not generated",
			args: args{
				relative: "internal/kind/kind.go",
				source:   "package kind\n",
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file, err := parser.ParseFile(token.NewFileSet(), tt.args.relative, tt.args.source, parser.ParseComments)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if diff := cmp.Diff(tt.want, Generated(tt.args.relative, file)); diff != "" {
				t.Errorf("Generated mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPatternsAfterRoot(t *testing.T) {
	type args struct {
		positional []string
	}
	tests := []struct {
		name    string
		args    args
		want    []string
		wantErr error
	}{
		{
			name: "no positional arguments means every package",
			args: args{
				positional: nil,
			},
			want: []string{"./..."},
		},
		{
			name: "only the root means every package",
			args: args{
				positional: []string{"."},
			},
			want: []string{"./..."},
		},
		{
			name: "patterns after the root are kept in order",
			args: args{
				positional: []string{".", "./hack/...", "./cmd"},
			},
			want: []string{"./hack/...", "./cmd"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, PatternsAfterRoot(tt.args.positional)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
