package rights_test

import (
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	isolatedPrefix = "$JS.TOKENS."
	localPrefix    = "$JS.API."
	unknownUser    = "admin"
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
