package rightstest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

func RoleGuards(tb testing.TB, name string) func(natsjs.ProbeScope) []natsjs.ProbeTarget {
	tb.Helper()
	guards, err := rights.RoleGuards(name)
	if err != nil {
		tb.Fatalf("RoleGuards(%q): %v", name, err)
	}
	return guards
}

func UserGuards(tb testing.TB, name string) func(natsjs.ProbeScope) []natsjs.ProbeTarget {
	tb.Helper()
	switch name {
	case rights.ProvisionerName:
		return rights.ProvisionerGuards
	case rights.TokensName:
		return rights.TokensGuards
	default:
		return RoleGuards(tb, name)
	}
}
