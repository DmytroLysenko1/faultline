package logtest_test

import (
	"io"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func TestRecordsSkipsAnUnterminatedLastLine(t *testing.T) {
	tests := []struct {
		name string
		args string
		want []string
	}{
		{
			name: "a second line cut in the middle",
			args: `{"msg":"first"}` + "\n" + `{"msg":"sec`,
			want: []string{"first"},
		},
		{
			name: "the only line is not finished",
			args: `{"msg":"first"}`,
		},
		{
			name: "both lines are finished",
			args: `{"msg":"first"}` + "\n" + `{"msg":"second"}` + "\n",
			want: []string{"first", "second"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}
			if _, err := io.WriteString(logs, tt.args); err != nil {
				t.Fatalf("write the log: %v", err)
			}
			difftest.Assert(t, "messages", tt.want, logtest.Messages(logs.Records(t)))
		})
	}
}
