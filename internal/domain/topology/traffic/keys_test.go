package traffic_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
)

func TestTheStoredNumbersOfTheSubjects(t *testing.T) {
	want := []traffic.SubjectKind{1, 2}
	got := []traffic.SubjectKind{
		traffic.SubjectNode,
		traffic.SubjectEdge,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("numbers in a checkpoint (-want +got):\n%s", diff)
	}
}
