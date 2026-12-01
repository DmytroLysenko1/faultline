package natsjs_test

import (
	"context"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
)

func roleWriteDeny() []string {
	return slices.Concat(natsjs.StreamWriteDeny(), natsjs.StreamDestroyDeny(), natsjs.MonitorDeny())
}

func TestEveryDenyMissingFromARoleOpensItsGuard(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    natsjs.WriteProbe
		wantErr string
	}{
		{
			name:    "the full role deny",
			wantErr: errorNone,
		},
		{
			name: "stream create",
			args: "$JS.API.STREAM.CREATE.*",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.CREATE.zz-probe"},
			},
			wantErr: errorOpen,
		},
		{
			name: "stream update",
			args: "$JS.API.STREAM.UPDATE.*",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.UPDATE.zz-probe"},
			},
			wantErr: errorOpen,
		},
		{
			name: "stream delete",
			args: "$JS.API.STREAM.DELETE.*",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.DELETE.zz-probe"},
			},
			wantErr: errorOpen,
		},
		{
			name: "stream restore",
			args: "$JS.API.STREAM.RESTORE.*",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.RESTORE.zz-probe"},
			},
			wantErr: errorOpen,
		},
		{
			name: "message delete",
			args: "$JS.API.STREAM.MSG.DELETE.*",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.MSG.DELETE.zz-probe"},
			},
			wantErr: errorOpen,
		},
		{
			name: "dead letter purge",
			args: "$JS.API.STREAM.PURGE.DLQ",
			want: natsjs.WriteProbe{
				Open: []string{"$JS.API.STREAM.PURGE.DLQ"},
			},
			wantErr: errorOpen,
		},
		{
			name: "account monitoring",
			args: "$SYS.REQ.ACCOUNT.>",
			want: natsjs.WriteProbe{
				Open: []string{"$SYS.REQ.ACCOUNT.PING.CONNZ"},
			},
			wantErr: errorOpen,
		},
		{
			name: "server monitoring",
			args: "$SYS.REQ.SERVER.>",
			want: natsjs.WriteProbe{
				Open: []string{"$SYS.REQ.SERVER.PING.CONNZ"},
			},
			wantErr: errorOpen,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			targets := slices.Concat(natsjs.StreamWriteGuards(), natsjs.MonitorGuards())
			link := startSubscriber(t, &subscribeArgs{
				publishDeny: lo.Without(roleWriteDeny(), tt.args),
			})
			ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
			defer cancel()

			probe, err := natsjs.ProbeWriteDenied(ctx, link, targets)

			if got := errorKind(err); got != tt.wantErr {
				t.Errorf("err = %v (%s), want %s", err, got, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, probe); diff != "" {
				t.Errorf("outcomes (-want +got):\n%s", diff)
			}
		})
	}
}
