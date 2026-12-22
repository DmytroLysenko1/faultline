package rolestacktest_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

func listeningRecord(component, address string) map[string]any {
	return map[string]any{
		"msg":       "lifecycle.listening",
		"component": component,
		"address":   address,
	}
}

func TestListeningAddressIsThatOfTheComponent(t *testing.T) {
	records := []map[string]any{
		{
			"msg":       "lifecycle.component_exit",
			"component": "api",
			"address":   "127.0.0.1:41000",
		},
		listeningRecord("otlp", "127.0.0.1:41001"),
		listeningRecord("api", "127.0.0.1:41002"),
	}
	difftest.Assert(t, "api address", "127.0.0.1:41002", rolestacktest.ListeningAddress(t, records, "api"))
}

func TestListeningAddressRefusesTwoRecordsOfOneComponent(t *testing.T) {
	tests := []struct {
		name string
		args []map[string]any
		want string
	}{
		{
			name: "two lives in one buffer",
			args: []map[string]any{
				listeningRecord("api", "127.0.0.1:41001"),
				listeningRecord("api", "127.0.0.1:41002"),
			},
			want: "2 records of component api",
		},
		{
			name: "another component only",
			args: []map[string]any{
				listeningRecord("otlp", "127.0.0.1:41001"),
			},
			want: "0 records of component api",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &waittest.FatalRecorder{
				TB: t,
			}
			recorder.Stopped(func() {
				rolestacktest.ListeningAddress(recorder, tt.args, "api")
			})
			difftest.Assert(t, "failure", tt.want, recorder.Failure)
		})
	}
}
