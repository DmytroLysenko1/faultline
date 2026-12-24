package operation_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
)

func TestTheStoredNumbersOfTheProtocols(t *testing.T) {
	want := []operation.Protocol{0, 1, 2, 3}
	got := []operation.Protocol{
		operation.ProtocolUnspecified,
		operation.ProtocolHTTP,
		operation.ProtocolGRPC,
		operation.ProtocolRPC,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("numbers in the journal and in a checkpoint (-want +got):\n%s", diff)
	}
}
