package dnslabel_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/dnslabel"
)

func TestValidAcceptsOnlyLowercaseDNSLabels(t *testing.T) {
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "letters, digits and an inner hyphen",
			args: "ingester-7f9c",
			want: true,
		},
		{
			name: "one character",
			args: "a",
			want: true,
		},
		{
			name: "63 bytes",
			args: strings.Repeat("a", dnslabel.MaxBytes),
			want: true,
		},
		{
			name: "64 bytes",
			args: strings.Repeat("a", dnslabel.MaxBytes+1),
		},
		{
			name: "empty",
		},
		{
			name: "an uppercase letter",
			args: "Ingester",
		},
		{
			name: "an underscore",
			args: "under_score",
		},
		{
			name: "a dot",
			args: "a.b",
		},
		{
			name: "a leading hyphen",
			args: "-a",
		},
		{
			name: "a trailing hyphen",
			args: "a-",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, dnslabel.Valid(tt.args)); diff != "" {
				t.Errorf("Valid(%q) (-want +got):\n%s", tt.args, diff)
			}
		})
	}
}

func TestCheckNamesTheValueThatIsNoLabel(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    string
		wantErr error
	}{
		{
			name: "a label",
			args: "ingester-7f9c",
		},
		{
			name:    "an uppercase letter",
			args:    "Ingester",
			want:    `"Ingester" is not a DNS label of at most 63 bytes`,
			wantErr: dnslabel.ErrInvalid,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := dnslabel.Check(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Check(%q) = %v, want %v", tt.args, err, tt.wantErr)
			}
			if err == nil {
				return
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("Check(%q) (-want +got):\n%s", tt.args, diff)
			}
		})
	}
}

func TestTheFirstLabelOfAHostnameIsLowered(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "the first label of a pod hostname",
			args: "ingester-7f9c.faultline.svc",
			want: "ingester-7f9c",
		},
		{
			name: "a developer hostname, lowered",
			args: "Dev-MacBook.local",
			want: "dev-macbook",
		},
		{
			name: "a hostname of one label",
			args: "ingester",
			want: "ingester",
		},
		{
			name: "a hostname that starts with a dot has an empty first label",
			args: ".local",
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, dnslabel.FirstLabel(tt.args)); diff != "" {
				t.Errorf("First (-want +got):\n%s", diff)
			}
		})
	}
}
