package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
)

func TestStartRefusesABrokenRouteRulesFile(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Clashing)
	values := withIdentity(t, map[string]string{
		envNATSURL:        testNATSURL,
		envRouteRulesFile: path,
		envCheckpointDir:  t.TempDir(),
	}, rights.AllName)
	want := "ROUTE_RULES_FILE: " + path + ": line 7: invalid route rules: " +
		`service 0, route 1: duplicates "/products/{sku}/reviews"`
	assertRefusedWithTheLine(t, commandAll, values, want)
}
