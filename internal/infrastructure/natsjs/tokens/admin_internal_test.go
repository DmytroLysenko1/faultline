package tokens

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
)

func TestTheBucketReportListsEveryFieldKeptAsFoundAndEveryInvalidEntry(t *testing.T) {
	tests := []struct {
		name string
		args BucketReport
		want string
	}{
		{
			name: "nothing kept",
			args: BucketReport{},
			want: "token bucket ready, grants: 0",
		},
		{
			name: "two fields kept",
			args: BucketReport{
				Grants: 2,
				Kept:   []string{"Compression", "Replicas"},
			},
			want: "token bucket ready, grants: 2; kept as found: Compression, Replicas",
		},
		{
			name: "an invalid entry",
			args: BucketReport{
				Grants:  2,
				Invalid: []string{"aaaaaaaaaaaa"},
			},
			want: "token bucket ready, grants: 2; invalid token entries: 1 (aaaaaaaaaaaa)",
		},
		{
			name: "a field kept and an invalid entry",
			args: BucketReport{
				Kept:    []string{"Replicas"},
				Invalid: []string{"aaaaaaaaaaaa"},
			},
			want: "token bucket ready, grants: 0; kept as found: Replicas; invalid token entries: 1 (aaaaaaaaaaaa)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.String()); diff != "" {
				t.Errorf("report (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheNoteCountsEveryInvalidEntryAndNamesTen(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "every entry is a grant",
		},
		{
			name: "two entries",
			args: []string{"aaaaaaaaaaaa", "bbbbbbbbbbbb"},
			want: "invalid token entries: 2 (aaaaaaaaaaaa, bbbbbbbbbbbb)",
		},
		{
			name: "ten entries",
			args: strings.Split("abcdefghij", ""),
			want: "invalid token entries: 10 (a, b, c, d, e, f, g, h, i, j)",
		},
		{
			name: "twelve entries",
			args: strings.Split("abcdefghijkl", ""),
			want: "invalid token entries: 12 (a, b, c, d, e, f, g, h, i, j and 2 more)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, InvalidEntriesNote(tt.args)); diff != "" {
				t.Errorf("note (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryAdminNoteNamesTheTokenAndItsNextStep(t *testing.T) {
	want := []string{
		"ingest token issued12345 for tenant shop is stored; " +
			"every ingester accepts it within 22s while NATS is reachable; switch clients after 30s",
		"ingest token revoked12345 revoked; every ingester refuses it within 22s while NATS is reachable",
		"ingest token absent123456 is absent: revoked just now or never existed; check faultline tokens list",
	}

	got := []string{
		IssuedNote("issued12345", "shop"),
		RevocationNote("revoked12345", tokenadmin.Revoked),
		RevocationNote("absent123456", tokenadmin.Absent),
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("notes (-want +got):\n%s", diff)
	}
}
