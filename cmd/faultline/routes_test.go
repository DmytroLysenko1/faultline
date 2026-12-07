package main

import (
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
)

func TestStartRefusesABrokenRouteRulesFile(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Clashing)
	var stderr strings.Builder
	limits := &recordedLimit{}
	code := realMain(&process{
		Args: []string{commandAll},
		Lookup: environment(map[string]string{
			envRouteRulesFile: path,
		}),
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: limits.setLimit,
		Stderr:         &stderr,
		Notify:         stoppedNotify,
	})
	if code != exitConfig || !strings.Contains(stderr.String(), path) {
		t.Errorf("realMain = %d, %q; want exit %d naming %s", code, stderr.String(), exitConfig, path)
	}
}
