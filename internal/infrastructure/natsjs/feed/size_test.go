package feed_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/feed"
)

func TestADeadLetterCarriesTheLargestRecordAndTheHeaderBudget(t *testing.T) {
	if got := feed.DeadLetterBytes(); got != 6_295_552 {
		t.Errorf("dead letter bytes = %d, want 6,295,552", got)
	}
}
