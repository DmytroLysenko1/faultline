package tokens

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
)

func TestTheBucketReportListsEveryFieldKeptAsFound(t *testing.T) {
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
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tt.args.String()); diff != "" {
				t.Errorf("report (-want +got):\n%s", diff)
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
