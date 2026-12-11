package placementmap_test

import (
	"errors"
	"strconv"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

func TestParseReadsRowsAndConcernRowsInAnyFieldOrder(t *testing.T) {
	content := "concern=env-read check=judgement reviewer=security owner=cmd/a\n" +
		"\n" +
		"internal/domain/a max=40 concerns=rule,timer split-plan=later layer=domain\n"
	got, err := placementmap.Parse(placementmap.Path, []byte(content))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	want := placementmap.Map{
		Rows: map[string]*placementmap.Row{
			"internal/domain/a": {
				Dir:      "internal/domain/a",
				Layer:    placementmap.LayerDomain,
				Concerns: []placementmap.Concern{"rule", "timer"},
				Split:    "later",
				MaxLines: 40,
				Line:     3,
			},
		},
		Concerns: []placementmap.ConcernRow{
			{
				Concern:  "env-read",
				Owner:    "cmd/a",
				Check:    "judgement",
				Reviewer: "security",
				Line:     1,
			},
		},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestParseRejectsBrokenRows(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr error
	}{
		{
			name:    "a concern row without its reviewer",
			content: "concern=x owner=cmd/a check=judgement\n",
			wantErr: placementmap.ErrConcernRow,
		},
		{
			name:    "a row that starts with a field",
			content: "layer=domain internal/domain/a\n",
			wantErr: placementmap.ErrNoDir,
		},
		{
			name:    "a max that is not a number",
			content: "internal/domain/a layer=domain max=x\n",
			wantErr: strconv.ErrSyntax,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := placementmap.Parse(placementmap.Path, []byte(tt.content))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(placementmap.Map{}, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLayerOfFollowsThePath(t *testing.T) {
	tests := []struct {
		name string
		dir  string
		want placementmap.Layer
	}{
		{
			name: "a domain package",
			dir:  "internal/domain/a",
			want: placementmap.LayerDomain,
		},
		{
			name: "a command",
			dir:  "cmd/a",
			want: placementmap.LayerCmd,
		},
		{
			name: "a shared package",
			dir:  "pkg/a",
			want: placementmap.LayerShared,
		},
		{
			name: "a guard tool",
			dir:  "hack/a",
			want: placementmap.LayerTool,
		},
		{
			name: "a harness package",
			dir:  "test/a",
			want: placementmap.LayerHarness,
		},
		{
			name: "an unknown internal layer",
			dir:  "internal/other/a",
			want: placementmap.LayerUnknown,
		},
		{
			name: "an unknown top dir",
			dir:  "tools/a",
			want: placementmap.LayerUnknown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, placementmap.LayerOf(tt.dir)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
