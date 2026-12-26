package rolestacktest

import (
	"slices"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/selfalert"
)

func AlertStates(tb testing.TB, evaluator *selfalert.Evaluator, events ...string) map[string]string {
	tb.Helper()
	states := map[string]string{}
	for _, alert := range evaluator.Alerts() {
		if slices.Contains(events, alert.Event) {
			states[alert.Event] = alert.State.String()
		}
	}
	if len(states) != len(events) {
		tb.Fatalf("alerts = %v, want one of each of %v", states, events)
	}
	return states
}
