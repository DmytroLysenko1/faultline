package tokens

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

func TestParseAPIPrefix(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    natsjs.APIPrefix
		wantErr error
	}{
		{
			name: "the local api",
			args: "$JS.API.",
			want: natsjs.LocalAPIPrefix,
		},
		{
			name: "the tokens import",
			args: "$JS.TOKENS.",
			want: IsolatedAPIPrefix,
		},
		{
			name:    "no trailing dot",
			args:    "$JS.TOKENS",
			wantErr: ErrUnknownAPIPrefix,
		},
		{
			name:    "an empty prefix",
			args:    "",
			wantErr: ErrUnknownAPIPrefix,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseAPIPrefix(tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ParseAPIPrefix = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("ParseAPIPrefix = %v, want a config refusal exactly when the prefix is refused", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("prefix (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnknownAPIPrefixNamesTheValidOnes(t *testing.T) {
	_, err := ParseAPIPrefix("JS.TOKENS.")

	want := `unknown tokens API prefix "JS.TOKENS.", want $JS.API. or $JS.TOKENS.`
	if diff := cmp.Diff(want, fmt.Sprint(err)); diff != "" {
		t.Errorf("error (-want +got):\n%s", diff)
	}
}
