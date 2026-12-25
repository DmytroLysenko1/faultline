package natsjs

import (
	"testing"
	"time"
)

func TestTheDialBudgetGivesEachOfTheThreeLinksATimeoutPerURL(t *testing.T) {
	options := settled{
		ConnOptions: ConnOptions{
			URLs:           []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4333"},
			ConnectTimeout: 5 * time.Second,
		},
	}
	if budget := options.dialBudget(); budget != 30*time.Second {
		t.Errorf("dial budget = %s for two urls of 5s each, want 30s", budget)
	}
}
