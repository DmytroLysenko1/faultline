package recovery_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/recovery"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func TestPanicBecomesInternalAndIsLogged(t *testing.T) {
	var logs bytes.Buffer
	handle := recovery.Handler(clocktest.Fixed{}, slog.New(slog.NewTextHandler(&logs, nil)))
	err := handle(t.Context(), connect.Spec{
		Procedure: faultlinev1connect.GraphServiceGetGraphProcedure,
	}, http.Header{}, "boom: secret detail")
	if diff := cmp.Diff(connect.CodeInternal, connect.CodeOf(err)); diff != "" {
		t.Errorf("code mismatch (-want +got):\n%s", diff)
	}
	if !errors.Is(err, graphservice.ErrInternal) {
		t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
	}
	if strings.Contains(err.Error(), "secret detail") {
		t.Errorf("the panic value leaked to the client: %v", err)
	}
	if strings.Contains(logs.String(), "secret detail") {
		t.Errorf("the panic value leaked to the log: %s", logs.String())
	}
	wantFragments := []string{
		"api.panic",
		"procedure=" + faultlinev1connect.GraphServiceGetGraphProcedure,
		"type=string",
		"stack=",
	}
	for _, want := range wantFragments {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log %q does not contain %q", logs.String(), want)
		}
	}
}

func TestARepeatedPanicIsLoggedOncePerInterval(t *testing.T) {
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	handle := recovery.Handler(clock, logtest.Logger(logs))
	for _, wait := range []time.Duration{0, 0, 0, limit.LogInterval} {
		clock.Advance(wait)
		err := handle(t.Context(), connect.Spec{}, http.Header{}, "boom")
		if !errors.Is(err, graphservice.ErrInternal) {
			t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
		}
	}
	got := logtest.Values(logs.All(t, "api.panic"), "suppressed_requests")
	difftest.Assert(t, "suppressed lines", []any{float64(0), float64(2)}, got)
}

func TestAPanicOfAnotherTypeIsLoggedAtOnce(t *testing.T) {
	const notAString = 7
	logs := &logtest.Buffer{}
	clock := clocktest.NewManual(time.Unix(0, 0))
	handle := recovery.Handler(clock, logtest.Logger(logs))
	for _, recovered := range []any{"boom", "boom", notAString, "boom"} {
		err := handle(t.Context(), connect.Spec{}, http.Header{}, recovered)
		if !errors.Is(err, graphservice.ErrInternal) {
			t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
		}
	}
	clock.Advance(limit.LogInterval)
	if err := handle(t.Context(), connect.Spec{}, http.Header{}, "boom"); !errors.Is(err, graphservice.ErrInternal) {
		t.Errorf("err = %v, want %v", err, graphservice.ErrInternal)
	}
	want := []map[string]any{
		panicLine("string", 0),
		panicLine("int", 0),
		panicLine("string", 2),
	}
	got := logtest.Picked(logs.All(t, "api.panic"), "type", "suppressed_requests")
	difftest.Assert(t, "panic lines", want, got)
}

func panicLine(panicType string, suppressed float64) map[string]any {
	return map[string]any{
		"type":                panicType,
		"suppressed_requests": suppressed,
	}
}
