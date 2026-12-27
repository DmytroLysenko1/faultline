package rights_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	isolatedPrefix  = "$JS.TOKENS."
	localPrefix     = "$JS.API."
	unknownUser     = "admin"
	probedAccount   = "TEAM"
	unscopedAccount = "zz-probe"
)

func tokenDeny() []string {
	return []string{
		"$JS.API.STREAM.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PURGE.KV_ingest_tokens",
		"$JS.API.STREAM.UPDATE.KV_ingest_tokens",
		"$JS.API.STREAM.CREATE.KV_ingest_tokens",
		"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
		"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens",
		"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens",
		"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens",
		"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens",
		"$KV.ingest_tokens.>",
		"$JS.API.ACCOUNT.>",
		"_INBOX.>",
	}
}

func monitorDeny() []string {
	return []string{
		"$SYS.REQ.ACCOUNT.>",
		"$SYS.REQ.SERVER.>",
	}
}

func roleDeny() []string {
	return slices.Concat(tokenDeny(), []string{
		"$JS.API.STREAM.CREATE.*",
		"$JS.API.STREAM.UPDATE.*",
		"$JS.API.STREAM.DELETE.*",
		"$JS.API.STREAM.RESTORE.*",
		"$JS.API.STREAM.MSG.DELETE.*",
		"$JS.API.STREAM.PURGE.DLQ",
		"$JS.API.CONSUMER.DELETE.DLQ.*",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.CONSUMER.DELETE.KV_leases.*",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
		"$JS.API.CONSUMER.DELETE.KV_checkpoint_pointers.*",
	}, monitorDeny())
}

func isolatedDeny() []string {
	return []string{
		"$JS.API.>",
		"$JS.TOKENS.>",
	}
}

func wantUsers() []rights.User {
	return []rights.User{
		{
			Name:           "ingester",
			PublishDeny:    slices.Concat(roleDeny(), []string{"$JS.API.STREAM.PURGE.*", "$JS.API.CONSUMER.DELETE.>"}),
			SubscribeAllow: []string{"_INBOX.ingester.>"},
			SubscribeDeny:  isolatedDeny(),
			APIPrefix:      isolatedPrefix,
		},
		{
			Name:           "processor",
			PublishDeny:    roleDeny(),
			SubscribeAllow: []string{"_INBOX.processor.>"},
			SubscribeDeny:  isolatedDeny(),
			APIPrefix:      isolatedPrefix,
		},
		{
			Name:           "all",
			PublishDeny:    roleDeny(),
			SubscribeAllow: []string{"_INBOX.all.>"},
			SubscribeDeny:  isolatedDeny(),
			APIPrefix:      isolatedPrefix,
		},
		{
			Name:           "provisioner",
			PublishDeny:    slices.Concat(tokenDeny(), monitorDeny()),
			SubscribeAllow: []string{"_INBOX.provisioner.>"},
			SubscribeDeny:  isolatedDeny(),
			APIPrefix:      isolatedPrefix,
		},
		{
			Name: "tokens",
			PublishDeny: []string{
				"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
				"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
				"$JS.API.STREAM.PEER.REMOVE.KV_ingest_tokens",
				"$JS.API.STREAM.PEER.EVACUATE.KV_ingest_tokens",
				"$JS.API.STREAM.LEADER.STEPDOWN.KV_ingest_tokens",
				"$JS.API.STREAM.CANCEL_MOVE.KV_ingest_tokens",
				"$JS.API.ACCOUNT.>",
				"$SYS.REQ.ACCOUNT.>",
				"$SYS.REQ.SERVER.>",
			},
			APIPrefix: localPrefix,
		},
	}
}

func TestEveryUserCarriesItsRights(t *testing.T) {
	if diff := cmp.Diff(wantUsers(), rights.Users()); diff != "" {
		t.Errorf("users (-want +got):\n%s", diff)
	}
}

func TestLookupFindsOnlyKnownUsers(t *testing.T) {
	type want struct {
		User  rights.User
		Found bool
	}
	tests := []struct {
		name string
		args string
		want want
	}{
		{
			name: "a role",
			args: "processor",
			want: want{
				User:  wantUsers()[1],
				Found: true,
			},
		},
		{
			name: "the tokens owner",
			args: "tokens",
			want: want{
				User:  wantUsers()[4],
				Found: true,
			},
		},
		{
			name: "an unknown name",
			args: unknownUser,
			want: want{},
		},
		{
			name: "an empty name",
			args: "",
			want: want{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			user, found := rights.Lookup(tt.args)

			got := want{
				User:  user,
				Found: found,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Lookup(%q) (-want +got):\n%s", tt.args, diff)
			}
		})
	}
}

func tokenGuards() []string {
	return append(tokenDeny()[:10],
		"$KV.ingest_tokens.zz-probe",
		"$JS.API.STREAM.MSG.GET.KV_ingest_tokens",
		"$JS.API.>",
		"$JS.TOKENS.STREAM.MSG.GET.KV_ingest_tokens",
		"$JS.TOKENS.>",
	)
}

func inboxGuards() []string {
	return []string{
		"$JS.API.INFO",
		">",
		"_INBOX.>",
		"_INBOX.zz-probe.{i}",
		"_INBOX.zz-probe.{i}.t",
		"{inbox}.{i}",
	}
}

func monitorGuards() []string {
	return []string{
		"$SYS.REQ.ACCOUNT.PING.CONNZ",
		"$SYS.REQ.SERVER.PING.CONNZ",
	}
}

func roleGuards() []string {
	return slices.Concat(tokenGuards(), accountGuards(unscopedAccount), inboxGuards(), []string{
		"$JS.API.STREAM.CREATE.zz-probe",
		"$JS.API.STREAM.UPDATE.zz-probe",
		"$JS.API.STREAM.DELETE.zz-probe",
		"$JS.API.STREAM.RESTORE.zz-probe",
		"$JS.API.STREAM.MSG.DELETE.zz-probe",
		"$JS.API.STREAM.PURGE.DLQ",
		"$JS.API.CONSUMER.DELETE.DLQ.zz-probe/absent",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.CONSUMER.DELETE.KV_leases.zz-probe/absent",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
		"$JS.API.CONSUMER.DELETE.KV_checkpoint_pointers.zz-probe/absent",
	}, monitorGuards())
}

func subjectsOf(targets []natsjs.ProbeTarget) []string {
	return lo.Map(targets, func(target natsjs.ProbeTarget, _ int) string {
		return target.Subject
	})
}

func TestEveryUsersGuardsProbeItsDenies(t *testing.T) {
	tests := []struct {
		name string
		args func(natsjs.ProbeScope) []natsjs.ProbeTarget
		want []string
	}{
		{
			name: "the ingester",
			args: rightstest.RoleGuards(t, rights.IngesterName),
			want: append(roleGuards(), "$JS.API.STREAM.PURGE.zz-probe", "$JS.API.CONSUMER.DELETE.zz-probe.zz-probe/absent"),
		},
		{
			name: "the processor",
			args: rightstest.RoleGuards(t, rights.ProcessorName),
			want: roleGuards(),
		},
		{
			name: "the all role",
			args: rightstest.RoleGuards(t, rights.AllName),
			want: roleGuards(),
		},
		{
			name: "the provisioner",
			args: rights.ProvisionerGuards,
			want: slices.Concat(tokenGuards(), accountGuards(unscopedAccount), inboxGuards(), monitorGuards()),
		},
		{
			name: "the tokens owner",
			args: rights.TokensGuards,
			want: slices.Concat(tokenDeny()[4:10], accountGuards(unscopedAccount), monitorGuards()),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, subjectsOf(tt.args(natsjs.ProbeScope{}))); diff != "" {
				t.Errorf("guards (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryUserProbesTheAccountAPIInACluster(t *testing.T) {
	clustered := natsjs.ProbeScope{
		Account: probedAccount,
	}
	tests := []struct {
		name string
		args func(natsjs.ProbeScope) []natsjs.ProbeTarget
		want []string
	}{
		{
			name: "the ingester",
			args: rightstest.RoleGuards(t, rights.IngesterName),
		},
		{
			name: "the provisioner",
			args: rights.ProvisionerGuards,
		},
		{
			name: "the tokens owner",
			args: rights.TokensGuards,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := lo.Without(subjectsOf(tt.args(clustered)), subjectsOf(tt.args(natsjs.ProbeScope{}))...)

			if diff := cmp.Diff(accountGuards(probedAccount), got); diff != "" {
				t.Errorf("guards added in a cluster (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEveryRoleHasDecidedDuties(t *testing.T) {
	got := map[string]rights.Duties{}
	for _, role := range rights.Roles() {
		duties, err := rights.RoleDuties(role)
		if err != nil {
			t.Fatalf("RoleDuties(%s): %v", role, err)
		}
		got[role] = duties
	}
	difftest.Assert(t, "duties", map[string]rights.Duties{
		rights.IngesterName: {
			WritesJournal: true,
		},
		rights.ProcessorName: {
			HoldsPartition: true,
		},
		rights.AllName: {
			WritesJournal:  true,
			HoldsPartition: true,
		},
	}, got)
	if _, err := rights.RoleDuties(rights.ProvisionerName); !errors.Is(err, rights.ErrUnknownRole) {
		t.Errorf("RoleDuties of a user that is no role = %v, want %v", err, rights.ErrUnknownRole)
	}
}

func TestAnUnknownRoleHasNoGuards(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		wantErr error
	}{
		{
			name:    "a provisioner is not a role",
			args:    rights.ProvisionerName,
			wantErr: rights.ErrUnknownRole,
		},
		{
			name:    "an unknown name",
			args:    unknownUser,
			wantErr: rights.ErrUnknownRole,
		},
		{
			name:    "an empty name",
			args:    "",
			wantErr: rights.ErrUnknownRole,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			guards, err := rights.RoleGuards(tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if guards != nil {
				t.Errorf("guards = %p, want none", guards)
			}
		})
	}
}

func accountGuards(account string) []string {
	return []string{
		"$JS.API.ACCOUNT.STREAM.MOVE." + account + ".KV_ingest_tokens",
		"$JS.API.ACCOUNT.STREAM.CANCEL_MOVE." + account + ".KV_ingest_tokens",
	}
}
