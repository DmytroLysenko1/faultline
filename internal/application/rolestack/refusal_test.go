package rolestack_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const fieldRefused fielderr.Name = "owner.Refused"

var errConfigRefused = errors.New("config refused")

func TestARefusalExitsWithTheConfigCodeOnlyWhenItIsAConfigRefusal(t *testing.T) {
	tests := []struct {
		name string
		args error
		want rolestack.ExitCode
	}{
		{
			name: "a config refusal",
			args: rolestack.ConfigRefusal(errConfigRefused),
			want: rolestack.ExitConfig,
		},
		{
			name: "a wrapped config refusal",
			args: errors.Join(errConfigRefused, rolestack.ConfigRefusal(errConfigRefused)),
			want: rolestack.ExitConfig,
		},
		{
			name: "a field error its owner refused",
			args: fmt.Errorf("build: %w", &fielderr.Error{
				Field: fieldRefused,
				Err:   errConfigRefused,
			}),
			want: rolestack.ExitConfig,
		},
		{
			name: "any other refusal",
			args: errConfigRefused,
			want: rolestack.ExitFailure,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, rolestack.RefusalCode(tt.args)); diff != "" {
				t.Errorf("code (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAConfigRefusalReadsAsItsCause(t *testing.T) {
	refusal := rolestack.ConfigRefusal(errConfigRefused)
	if diff := cmp.Diff(errConfigRefused.Error(), refusal.Error()); diff != "" {
		t.Errorf("message (-want +got):\n%s", diff)
	}
	if !errors.Is(refusal, errConfigRefused) {
		t.Errorf("ConfigRefusal = %v, want it to wrap %v", refusal, errConfigRefused)
	}
}

func TestNoErrorIsNoConfigRefusal(t *testing.T) {
	if refusal := rolestack.ConfigRefusal(nil); refusal != nil {
		t.Errorf("ConfigRefusal(nil) = %v, want nil", refusal)
	}
}
