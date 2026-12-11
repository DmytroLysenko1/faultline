package symbols

import (
	"go/ast"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/hack/internal/load/loadtest"
)

const afterFuncLine = 23

func declaration(t *testing.T, pkg load.Package, name string) *ast.FuncDecl {
	t.Helper()
	for _, file := range pkg.Files {
		for _, declared := range file.Decls {
			function, ok := declared.(*ast.FuncDecl)
			if ok && function.Name.Name == name {
				return function
			}
		}
	}
	t.Fatalf("no function %q in the fixture", name)
	return nil
}

func resolvedInFixture(pkg load.Package) map[Symbol]bool {
	resolved := map[Symbol]bool{}
	for _, file := range pkg.Files {
		ast.Inspect(file, func(node ast.Node) bool {
			identifier, ok := node.(*ast.Ident)
			if !ok {
				return true
			}
			if symbol, found := Resolve(pkg.Info, identifier); found {
				resolved[symbol] = true
			}
			return true
		})
	}
	return resolved
}

func sym(pkg, owner, name string) Symbol {
	return Symbol{
		Package: pkg,
		Owner:   owner,
		Name:    name,
	}
}

func allSets() map[string]Set {
	return map[string]Set{
		"TimeWaits":      TimeWaits(),
		"Deadlines":      Deadlines(),
		"Timers":         Timers(),
		"Spawns":         Spawns(),
		"Classification": Classification(),
		"ErrorWrap":      ErrorWrap(),
		"ErrorJoin":      ErrorJoin(),
		"ErrorNew":       ErrorNew(),
		"ErrorPlumbing":  ErrorPlumbing(),
		"Membership":     Membership(),
		"Exit":           Exit(),
		"EnvReads":       EnvReads(),
		"Bubble":         Bubble(),
		"LeakVerify":     LeakVerify(),
		"EnvInjection":   EnvInjection(),
	}
}

func TestSetsListExactlyTheirMembers(t *testing.T) {
	tests := []struct {
		name string
		args Set
		want Set
	}{
		{
			name: "TimeWaits",
			args: TimeWaits(),
			want: Set{
				sym("time", "", "Sleep"), sym("time", "", "After"), sym("time", "", "AfterFunc"),
				sym("time", "", "Tick"), sym("time", "", "NewTicker"), sym("time", "", "NewTimer"),
			},
		},
		{
			name: "Deadlines",
			args: Deadlines(),
			want: Set{
				sym("context", "", "WithTimeout"), sym("context", "", "WithTimeoutCause"),
				sym("context", "", "WithDeadline"), sym("context", "", "WithDeadlineCause"),
			},
		},
		{
			name: "Timers is waits, deadlines and context.AfterFunc",
			args: Timers(),
			want: Set{
				sym("time", "", "Sleep"), sym("time", "", "After"), sym("time", "", "AfterFunc"),
				sym("time", "", "Tick"), sym("time", "", "NewTicker"), sym("time", "", "NewTimer"),
				sym("context", "", "WithTimeout"), sym("context", "", "WithTimeoutCause"),
				sym("context", "", "WithDeadline"), sym("context", "", "WithDeadlineCause"),
				sym("context", "", "AfterFunc"),
			},
		},
		{
			name: "Spawns",
			args: Spawns(),
			want: Set{
				sym("sync", "WaitGroup", "Go"), sym("golang.org/x/sync/errgroup", "Group", "Go"),
				sym("golang.org/x/sync/errgroup", "Group", "TryGo"), sym("time", "", "AfterFunc"),
				sym("context", "", "AfterFunc"),
			},
		},
		{
			name: "Classification",
			args: Classification(),
			want: Set{sym("errors", "", "Is"), sym("errors", "", "As"), sym("errors", "", "AsType")},
		},
		{
			name: "ErrorWrap",
			args: ErrorWrap(),
			want: Set{sym("fmt", "", "Errorf")},
		},
		{
			name: "ErrorJoin",
			args: ErrorJoin(),
			want: Set{sym("errors", "", "Join")},
		},
		{
			name: "ErrorNew",
			args: ErrorNew(),
			want: Set{sym("errors", "", "New")},
		},
		{
			name: "ErrorPlumbing",
			args: ErrorPlumbing(),
			want: Set{
				sym("fmt", "", "Errorf"), sym("errors", "", "Join"), sym("errors", "", "New"),
				sym("errors", "", "Is"), sym("errors", "", "As"), sym("errors", "", "AsType"),
				sym("errors", "", "Unwrap"),
			},
		},
		{
			name: "Membership",
			args: Membership(),
			want: Set{sym("slices", "", "Contains"), sym("slices", "", "Index")},
		},
		{
			name: "Exit",
			args: Exit(),
			want: Set{sym("os", "", "Exit")},
		},
		{
			name: "EnvReads",
			args: EnvReads(),
			want: Set{
				sym("os", "", "Getenv"), sym("os", "", "LookupEnv"), sym("os", "", "Environ"),
				sym("os", "", "ExpandEnv"), sym("os", "", "Expand"),
				sym("syscall", "", "Getenv"), sym("syscall", "", "Environ"),
				sym("os", "", "UserHomeDir"), sym("os", "", "UserConfigDir"), sym("os", "", "UserCacheDir"),
				sym("os", "", "TempDir"), sym("net/http", "", "ProxyFromEnvironment"),
			},
		},
		{
			name: "Bubble",
			args: Bubble(),
			want: Set{sym("testing/synctest", "", "Test")},
		},
		{
			name: "LeakVerify",
			args: LeakVerify(),
			want: Set{sym("go.uber.org/goleak", "", "VerifyTestMain")},
		},
		{
			name: "EnvInjection",
			args: EnvInjection(),
			want: Set{sym("os", "", "LookupEnv")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryListedSymbolResolvesToARealStdFunction(t *testing.T) {
	resolved := resolvedInFixture(loadtest.Fixture(t, "testdata/p.go", "testdata/quiet.go"))
	for name, set := range allSets() {
		t.Run(name, func(t *testing.T) {
			for _, symbol := range set {
				if !resolved[symbol] {
					t.Errorf("%+v is not a function the type checker resolves", symbol)
				}
			}
		})
	}
}

func TestEnvReadsFlagsEveryEnvironmentDependentCall(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go", "testdata/quiet.go")
	environment := declaration(t, pkg, "environment")
	tests := []struct {
		name string
		args string
	}{
		{
			name: "os.Getenv",
			args: "Getenv",
		},
		{
			name: "os.LookupEnv",
			args: "LookupEnv",
		},
		{
			name: "os.Environ",
			args: "Environ",
		},
		{
			name: "os.ExpandEnv",
			args: "ExpandEnv",
		},
		{
			name: "os.Expand",
			args: "Expand",
		},
		{
			name: "os.UserHomeDir",
			args: "UserHomeDir",
		},
		{
			name: "os.UserConfigDir",
			args: "UserConfigDir",
		},
		{
			name: "os.UserCacheDir",
			args: "UserCacheDir",
		},
		{
			name: "os.TempDir",
			args: "TempDir",
		},
		{
			name: "net/http.ProxyFromEnvironment",
			args: "ProxyFromEnvironment",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			found := false
			ast.Inspect(environment, func(node ast.Node) bool {
				identifier, ok := node.(*ast.Ident)
				if ok && identifier.Name == tt.args && EnvReads().Uses(pkg.Info, identifier) {
					found = true
				}
				return true
			})
			if !found {
				t.Errorf("EnvReads did not flag %s", tt.args)
			}
		})
	}
}

func TestUsedInTellsWhichFunctionsTouchASet(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go", "testdata/quiet.go")
	type args struct {
		set      Set
		function string
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "time waits in timeWaits",
			args: args{TimeWaits(), "timeWaits"},
			want: true,
		},
		{
			name: "time waits not in deadlines",
			args: args{TimeWaits(), "deadlines"},
			want: false,
		},
		{
			name: "timers cover deadlines",
			args: args{Timers(), "deadlines"},
			want: true,
		},
		{
			name: "deadlines not in timeWaits",
			args: args{Deadlines(), "timeWaits"},
			want: false,
		},
		{
			name: "plumbing in errorsUsed",
			args: args{ErrorPlumbing(), "errorsUsed"},
			want: true,
		},
		{
			name: "membership in membership",
			args: args{Membership(), "membership"},
			want: true,
		},
		{
			name: "exit in environment",
			args: args{Exit(), "environment"},
			want: true,
		},
		{
			name: "nothing in quiet",
			args: args{EnvReads(), "quiet"},
			want: false,
		},
		{
			name: "bubble in harness",
			args: args{Bubble(), "harness"},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.args.set.UsedIn(pkg.Info, declaration(t, pkg, tt.args.function)); got != tt.want {
				t.Errorf("UsedIn = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHasIsExactSymbolEquality(t *testing.T) {
	tests := []struct {
		name string
		args Symbol
		want bool
	}{
		{
			name: "listed",
			args: sym("os", "", "Exit"),
			want: true,
		},
		{
			name: "same name other package",
			args: sym("mine", "", "Exit"),
			want: false,
		},
		{
			name: "same name with an owner",
			args: sym("os", "File", "Exit"),
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Exit().Has(tt.args); got != tt.want {
				t.Errorf("Has = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSpawnRecognisesGoStatementsAndSpawningCalls(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go", "testdata/quiet.go")
	var goStatement ast.Node
	var waitGo *ast.Ident
	var plainCall *ast.Ident
	for _, file := range pkg.Files {
		ast.Inspect(file, func(node ast.Node) bool {
			switch typed := node.(type) {
			case *ast.GoStmt:
				goStatement = typed
			case *ast.Ident:
				waitGo = pick(waitGo, typed, "Go", pkg)
				plainCall = pick(plainCall, typed, "Contains", pkg)
			}
			return true
		})
	}
	tests := []struct {
		name string
		args ast.Node
		want bool
	}{
		{
			name: "go statement",
			args: goStatement,
			want: true,
		},
		{
			name: "WaitGroup.Go identifier",
			args: waitGo,
			want: true,
		},
		{
			name: "slices.Contains identifier",
			args: plainCall,
			want: false,
		},
		{
			name: "a block",
			args: &ast.BlockStmt{},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Spawn(pkg.Info, tt.args); got != tt.want {
				t.Errorf("Spawn = %v, want %v", got, tt.want)
			}
		})
	}
}

func pick(current, candidate *ast.Ident, name string, pkg load.Package) *ast.Ident {
	if current == nil && candidate.Name == name && pkg.Info.Uses[candidate] != nil {
		return candidate
	}
	return current
}

func TestFirstSpawnIsTheEarliestInSourceOrder(t *testing.T) {
	pkg := loadtest.Fixture(t, "testdata/p.go", "testdata/quiet.go")
	node := FirstSpawn(pkg.Info, pkg.Files[0])
	identifier, ok := node.(*ast.Ident)
	if !ok {
		t.Fatalf("first spawn = %T, want the time.AfterFunc identifier", node)
	}
	got := struct {
		Name string
		Line int
	}{
		Name: identifier.Name,
		Line: pkg.Fset.Position(identifier.Pos()).Line,
	}
	want := struct {
		Name string
		Line int
	}{
		Name: "AfterFunc",
		Line: afterFuncLine,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
	if quiet := FirstSpawn(pkg.Info, pkg.Files[1]); quiet != nil {
		t.Errorf("first spawn in a file without any = %v, want nil", quiet)
	}
}
