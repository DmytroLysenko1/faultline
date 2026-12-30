package graphservice_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1/faultlinev1connect"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/apiunit/apiunittest"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/limit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

type overdueWriter struct {
	http.ResponseWriter
}

func (overdueWriter) Write([]byte) (int, error) {
	return 0, os.ErrDeadlineExceeded
}

func TestOneRequestCountsOneMissedDeadline(t *testing.T) {
	logs := &logtest.Buffer{}
	unserved := apiunittest.Unserved(t, logtest.Logger(logs))
	next := http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		for range 2 {
			if _, err := response.Write([]byte("answer")); err == nil {
				t.Error("the failed write is hidden from the handler")
			}
		}
	})
	admission, err := graphservice.NewAdmission(1, unserved, next)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	target := faultlinev1connect.GraphServiceGetGraphProcedure
	admission.ServeHTTP(overdueWriter{
		ResponseWriter: httptest.NewRecorder(),
	}, httptest.NewRequestWithContext(t.Context(), http.MethodPost, target, nil))
	difftest.Assert(t, "missed deadlines", limit.Stats{
		DeadlineExceeded: [limit.StageCount]uint64{
			limit.StageAnswer: 1,
		},
	}, unserved.Stats())
	difftest.Assert(t, "the line of the deadline", map[string]any{
		"stage":     "answer",
		"procedure": target,
	}, logtest.PickedValues(logs.Event(t, "api.deadline_exceeded"), "stage", "procedure"))
}
