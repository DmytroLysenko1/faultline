package rolestacktest

import (
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

func ListeningAddress(t testing.TB, records []map[string]any, component string) string {
	t.Helper()
	matched := lo.Filter(records, func(record map[string]any, _ int) bool {
		return record["msg"] == rolestack.EventListening && record["component"] == component
	})
	if len(matched) != 1 {
		t.Fatalf("%d records of component %s", len(matched), component)
	}
	address, _ := matched[0]["address"].(string)
	return address
}
