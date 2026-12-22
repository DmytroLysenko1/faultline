package otlptest

import (
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/admission"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/connlimit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

type timeSource interface {
	Now() time.Time
}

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

func Limited(tb testing.TB, inner net.Listener, limits connlimit.Limits, clock timeSource) *connlimit.Listener {
	tb.Helper()
	listener, err := connlimit.NewListener(inner, limits, clock, slog.New(slog.DiscardHandler))
	if err != nil {
		tb.Fatalf("connlimit.NewListener: %v", err)
	}
	return listener
}
