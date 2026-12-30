package recovery_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/recovery"
)

func TestPanicBecomesInternalAndIsLogged(t *testing.T) {
	var logs bytes.Buffer
	handle := recovery.Handler(slog.New(slog.NewTextHandler(&logs, nil)))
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
