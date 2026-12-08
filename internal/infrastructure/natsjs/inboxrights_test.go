package natsjs_test

import (
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

func TestParseInboxPrefix(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    string
		wantErr error
	}{
		{
			name: "a role prefix",
			args: "_INBOX.ingester2",
			want: "_INBOX.ingester2",
		},
		{
			name:    "the bare inbox root",
			args:    "_INBOX.",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name:    "a wildcard",
			args:    "_INBOX.*",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name:    "a second token",
			args:    "_INBOX.a.b",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name:    "upper case",
			args:    "_INBOX.Processor",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
		{
			name:    "another root",
			args:    "_REPLY.processor",
			wantErr: natsjs.ErrInvalidInboxPrefix,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := natsjs.ParseInboxPrefix(tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ParseInboxPrefix = %v, want %v", err, tt.wantErr)
			}
			if errors.Is(err, fielderr.ErrConfig) != (tt.wantErr != nil) {
				t.Errorf("ParseInboxPrefix = %v, want a config refusal exactly when the prefix is refused", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("prefix (-want +got):\n%s", diff)
			}
		})
	}
}
