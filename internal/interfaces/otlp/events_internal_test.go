package otlp

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/decodelimit"
)

func TestADecodeRejectionIsNamedByItsClass(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "too heavy",
			args: decodelimit.ErrTooHeavy,
			want: "too_heavy",
		},
		{
			name: "too deep",
			args: decodelimit.ErrTooDeep,
			want: "too_deep",
		},
		{
			name: "malformed",
			args: fmt.Errorf("request: %w", decodelimit.ErrMalformed),
			want: "malformed",
		},
		{
			name: "a class nobody listed",
			args: errors.New("a new class"),
			want: "unclassified",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, decodeReason(tt.args)); diff != "" {
				t.Errorf("reason (-want +got):\n%s", diff)
			}
		})
	}
}
