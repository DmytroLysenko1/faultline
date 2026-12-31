package natsexit_test

import (
	"context"
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func TestOnlyAForcedCloseBecomesAWarning(t *testing.T) {
	brokenSocket := errors.New("the descriptor is broken")
	tests := []struct {
		name    string
		args    error
		want    error
		links   []any
		reasons []any
	}{
		{
			name:    "a clean close",
			links:   []any{},
			reasons: []any{},
		},
		{
			name: "two links closed by force",
			args: &natsjs.CutError{
				Links: []natsjs.CutLink{
					{
						Role:   "publish",
						Reason: natsjs.CutWhileWriting,
					},
					{
						Role:   "feed",
						Reason: natsjs.CutUnanswered,
						Err:    brokenSocket,
					},
				},
			},
			links: []any{"publish", "feed"},
			reasons: []any{
				"a write was stuck in the socket",
				"nats did not end the connection in time: the descriptor is broken",
			},
		},
		{
			name:    "any other failure",
			args:    context.DeadlineExceeded,
			want:    context.DeadlineExceeded,
			links:   []any{},
			reasons: []any{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logtest.Buffer{}

			err := natsexit.WarnCut(t.Context(), logtest.Logger(logs), tt.args)

			if !errors.Is(err, tt.want) {
				t.Errorf("WarnCut = %v, want %v", err, tt.want)
			}
			warned := logs.All(t, "nats.closed_by_force")
			difftest.Assert(t, "links", tt.links, logtest.Values(warned, "connection"))
			difftest.Assert(t, "reasons", tt.reasons, logtest.Values(warned, "reason"))
			for _, line := range warned {
				difftest.Assert(t, "level", any(logtest.LevelWarn), line["level"])
			}
		})
	}
}
