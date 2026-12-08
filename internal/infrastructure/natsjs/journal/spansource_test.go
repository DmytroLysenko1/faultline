package journal_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
)

func TestASpanSourceHandsOutTheJournalOpenedAtTheCall(t *testing.T) {
	first, second := new(journal.Journal), new(journal.Journal)
	current := first
	source := journal.SpanSource(func() *journal.Journal {
		return current
	})

	before := source()
	current = second
	after := source()

	if before != first || after != second {
		t.Errorf("span source = %p then %p, want %p then %p", before, after, first, second)
	}
}
