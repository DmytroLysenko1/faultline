package otlp

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const nilDereferenceType = "runtime.errorString"

type grpcPanic struct {
	Code    codes.Code
	Message string
	Panics  uint64
	Records []map[string]any
}

func TestAPanicOutsideRunIsAnInternalAnswerOnGRPC(t *testing.T) {
	fixture := newRunFixture(t, acceptFunc(accepting))
	fixture.export.admission = nil
	err := fixture.handleError(t, decodeNothing)
	answer := status.Convert(err)
	got := grpcPanic{
		Code:    answer.Code(),
		Message: answer.Message(),
		Panics:  fixture.export.events.panicCount.Load(),
		Records: logtest.Picked(fixture.logs.All(t, panicEvent), "kind", "type"),
	}
	want := grpcPanic{
		Code:    codes.Internal,
		Message: "internal error",
		Panics:  1,
		Records: []map[string]any{
			{
				"kind": handlerPanicKind,
				"type": nilDereferenceType,
			},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("handler panic (-want +got):\n%s", diff)
	}
}
