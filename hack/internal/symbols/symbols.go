package symbols

import (
	"go/ast"
	"go/types"
	"slices"
)

type Set []Symbol

const (
	timePackage     = "time"
	contextPackage  = "context"
	errorsPackage   = "errors"
	osPackage       = "os"
	syscallPackage  = "syscall"
	fmtPackage      = "fmt"
	slicesPackage   = "slices"
	syncPackage     = "sync"
	errgroupPackage = "golang.org/x/sync/errgroup"
	synctestPackage = "testing/synctest"
	httpPackage     = "net/http"
	cmpPackage      = "cmp"
	universe        = ""
)

func TimeWaits() Set {
	return Set{
		{
			Package: timePackage,
			Name:    "Sleep",
		},
		{
			Package: timePackage,
			Name:    "After",
		},
		{
			Package: timePackage,
			Name:    "AfterFunc",
		},
		{
			Package: timePackage,
			Name:    "Tick",
		},
		{
			Package: timePackage,
			Name:    "NewTicker",
		},
		{
			Package: timePackage,
			Name:    "NewTimer",
		},
	}
}

func Deadlines() Set {
	return Set{
		{
			Package: contextPackage,
			Name:    "WithTimeout",
		},
		{
			Package: contextPackage,
			Name:    "WithTimeoutCause",
		},
		{
			Package: contextPackage,
			Name:    "WithDeadline",
		},
		{
			Package: contextPackage,
			Name:    "WithDeadlineCause",
		},
	}
}

func Timers() Set {
	return slices.Concat(TimeWaits(), Deadlines(), Set{{
		Package: contextPackage,
		Name:    "AfterFunc",
	}})
}

func Spawns() Set {
	return Set{
		{
			Package: syncPackage,
			Owner:   "WaitGroup",
			Name:    "Go",
		},
		{
			Package: errgroupPackage,
			Owner:   "Group",
			Name:    "Go",
		},
		{
			Package: errgroupPackage,
			Owner:   "Group",
			Name:    "TryGo",
		},
		{
			Package: timePackage,
			Name:    "AfterFunc",
		},
		{
			Package: contextPackage,
			Name:    "AfterFunc",
		},
	}
}

func Classification() Set {
	return Set{
		{
			Package: errorsPackage,
			Name:    "Is",
		},
		{
			Package: errorsPackage,
			Name:    "As",
		},
		{
			Package: errorsPackage,
			Name:    "AsType",
		},
	}
}

func ErrorWrap() Set {
	return Set{{
		Package: fmtPackage,
		Name:    "Errorf",
	}}
}

func ErrorJoin() Set {
	return Set{{
		Package: errorsPackage,
		Name:    "Join",
	}}
}

func ErrorNew() Set {
	return Set{{
		Package: errorsPackage,
		Name:    "New",
	}}
}

func ErrorPlumbing() Set {
	return slices.Concat(ErrorWrap(), ErrorJoin(), ErrorNew(), Classification(), Set{
		{
			Package: errorsPackage,
			Name:    "Unwrap",
		},
	})
}

func ChoiceCalls() Set {
	return Set{{
		Package: cmpPackage,
		Name:    "Or",
	}}
}

func ChoiceBuiltins() Set {
	return named(universe, "min", "max")
}

func Membership() Set {
	return Set{
		{
			Package: slicesPackage,
			Name:    "Contains",
		},
		{
			Package: slicesPackage,
			Name:    "Index",
		},
	}
}

func Exit() Set {
	return Set{{
		Package: osPackage,
		Name:    "Exit",
	}}
}

func EnvReads() Set {
	return slices.Concat(
		named(osPackage, "Getenv", "LookupEnv", "Environ", "ExpandEnv", "Expand"),
		named(syscallPackage, "Getenv", "Environ"),
		named(osPackage, "UserHomeDir", "UserConfigDir", "UserCacheDir", "TempDir"),
		named(httpPackage, "ProxyFromEnvironment"),
	)
}

func named(packagePath string, names ...string) Set {
	set := make(Set, 0, len(names))
	for _, name := range names {
		set = append(set, Symbol{
			Package: packagePath,
			Name:    name,
		})
	}
	return set
}

func Bubble() Set {
	return Set{{
		Package: synctestPackage,
		Name:    "Test",
	}}
}

func (s Set) Has(symbol Symbol) bool {
	return slices.Contains(s, symbol)
}

func (s Set) Uses(info *types.Info, identifier *ast.Ident) bool {
	symbol, ok := Resolve(info, identifier)
	return ok && s.Has(symbol)
}

func (s Set) UsedIn(info *types.Info, node ast.Node) bool {
	found := false
	ast.Inspect(node, func(child ast.Node) bool {
		identifier, ok := child.(*ast.Ident)
		if ok && s.Uses(info, identifier) {
			found = true
		}
		return !found
	})
	return found
}

func Spawn(info *types.Info, node ast.Node) bool {
	switch typed := node.(type) {
	case *ast.GoStmt:
		return true
	case *ast.Ident:
		return Spawns().Uses(info, typed)
	}
	return false
}

func FirstSpawn(info *types.Info, file *ast.File) ast.Node {
	var found ast.Node
	ast.Inspect(file, func(node ast.Node) bool {
		if found == nil && Spawn(info, node) {
			found = node
		}
		return found == nil
	})
	return found
}

func LeakVerify() Set {
	return Set{{
		Package: "go.uber.org/goleak",
		Name:    "VerifyTestMain",
	}}
}

func EnvInjection() Set {
	return Set{{
		Package: osPackage,
		Name:    "LookupEnv",
	}}
}
