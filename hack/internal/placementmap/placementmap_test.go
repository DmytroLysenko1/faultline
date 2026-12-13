package placementmap_test

import (
	"errors"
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
			content: "concern=budget owner=cmd/a check=judgement\n",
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
			wantErr: placementmap.ErrNotDecimal,
		},
		{
			name:    "a max too large for an int",
			content: "internal/domain/a layer=domain max=99999999999999999999\n",
			wantErr: placementmap.ErrTooLarge,
		},
		{
			name:    "a max with a leading zero",
			content: "internal/domain/a layer=domain max=007\n",
			wantErr: placementmap.ErrLeadingZero,
		},
		{
			name:    "a row with an unknown key",
			content: "internal/domain/a layer=domain owner=cmd/a\n",
			wantErr: placementmap.ErrUnknownKey,
		},
		{
			name:    "a concern row with an unknown key",
			content: "concern=budget owner=cmd/a check=judgement reviewer=security layer=domain\n",
			wantErr: placementmap.ErrUnknownKey,
		},
		{
			name:    "a row with an unknown layer",
			content: "internal/domain/a layer=core\n",
			wantErr: placementmap.ErrBadLayer,
		},
		{
			name:    "a row without a layer",
			content: "internal/domain/a concerns=rule\n",
			wantErr: placementmap.ErrBadLayer,
		},
		{
			name:    "a garbage line",
			content: "internal/domain/a is the domain\n",
			wantErr: placementmap.ErrNotPair,
		},
		{
			name:    "a concern row with a bare word",
			content: "concern=budget owner=cmd/a check=judgement reviewer=security later\n",
			wantErr: placementmap.ErrNotPair,
		},
		{
			name:    "a second row for one dir",
			content: "internal/domain/a layer=domain\ninternal/domain/a layer=application\n",
			wantErr: placementmap.ErrDuplicate,
		},
		{
			name:    "a key twice in one row",
			content: "internal/domain/a layer=domain max=4 max=9\n",
			wantErr: placementmap.ErrRepeated,
		},
		{
			name:    "a second concerns list in one row",
			content: "internal/domain/a layer=domain concerns=rule concerns=timer\n",
			wantErr: placementmap.ErrRepeated,
		},
		{
			name:    "a key twice in one concern row",
			content: "concern=budget owner=cmd/a owner=cmd/b check=judgement reviewer=security\n",
			wantErr: placementmap.ErrRepeated,
		},
		{
			name:    "a negative max",
			content: "internal/domain/a layer=domain max=-1\n",
			wantErr: placementmap.ErrNotDecimal,
		},
		{
			name:    "a max with a plus sign",
			content: "internal/domain/a layer=domain max=+4\n",
			wantErr: placementmap.ErrNotDecimal,
		},
		{
			name:    "a negative max too large for an int is named not decimal first",
			content: "internal/domain/a layer=domain max=-99999999999999999999\n",
			wantErr: placementmap.ErrNotDecimal,
		},
		{
			name:    "a concern twice in one list",
			content: "internal/domain/a layer=domain concerns=rule,timer,rule\n",
			wantErr: placementmap.ErrListedTwice,
		},
		{
			name:    "an empty split plan",
			content: "internal/domain/a layer=domain split-plan=\n",
			wantErr: placementmap.ErrEmpty,
		},
		{
			name:    "an empty concern owner",
			content: "concern=budget owner= check=judgement reviewer=security\n",
			wantErr: placementmap.ErrEmpty,
		},
		{
			name:    "an unknown concern in a row",
			content: "internal/domain/a layer=domain concerns=rule,rules\n",
			wantErr: placementmap.ErrConcern,
		},
		{
			name:    "an empty item in a concerns list",
			content: "internal/domain/a layer=domain concerns=rule,\n",
			wantErr: placementmap.ErrConcern,
		},
		{
			name:    "a concern row for an unknown concern",
			content: "concern=budgets owner=cmd/a check=judgement reviewer=security\n",
			wantErr: placementmap.ErrConcern,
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

func TestParseNamesTheLineOfABrokenRow(t *testing.T) {
	content := "internal/domain/a layer=domain\n\ninternal/domain/b layer=domain owner=cmd/a\n"
	_, err := placementmap.Parse(placementmap.Path, []byte(content))
	want := placementmap.Path + `:3: "owner": unknown key`
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v, want %s", err, want)
	}
}

func TestParseNamesTheFileAndLineOfARejectedValue(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{
			name:    "a negative max",
			content: "internal/domain/a layer=domain\n\ninternal/domain/b layer=domain max=-2\n",
			want:    `hack/placement.map:3: "-2": max= is not a plain decimal number`,
		},
		{
			name:    "a max with a plus sign",
			content: "internal/domain/a layer=domain\ninternal/domain/b layer=domain max=+4\n",
			want:    `hack/placement.map:2: "+4": max= is not a plain decimal number`,
		},
		{
			name:    "a max with a leading zero",
			content: "internal/domain/a layer=domain\ninternal/domain/b layer=domain max=007\n",
			want:    `hack/placement.map:2: "007": max= starts with a zero`,
		},
		{
			name:    "a max too large for an int",
			content: "internal/domain/a layer=domain max=99999999999999999999\n",
			want:    `hack/placement.map:1: "99999999999999999999": max= does not fit an int`,
		},
		{
			name:    "a concern twice in one list",
			content: "\ninternal/domain/a layer=domain concerns=rule,timer,rule\n",
			want:    `hack/placement.map:2: "rule": concern listed twice in one row`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := placementmap.Parse(placementmap.Path, []byte(tt.content))
			if err == nil {
				t.Fatal("Parse accepted the map")
			}
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
