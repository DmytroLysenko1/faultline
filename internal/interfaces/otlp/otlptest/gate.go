package otlptest

import (
	"net"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

type NoMarks struct{}

func (NoMarks) Authenticated(_ net.Addr, _ credential.ID) {}

func Gate(tb testing.TB, limits admission.Limits) *admission.Gate {
	tb.Helper()
	books, err := admission.New(limits, clock.System{})
	if err != nil {
		tb.Fatalf("admission.New: %v", err)
	}
	return &admission.Gate{
		Admission: books,
		Marks:     NoMarks{},
	}
}
