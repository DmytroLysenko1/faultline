package main

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
)

const (
	dropMarker    = "-drop"
	publishList   = "publish"
	subscribeList = "subscribe"
)

type denyEntry struct {
	List    string
	Subject string
}

type droppedDeny struct {
	User       string
	CleanOpens []string
	Covered    []denyEntry
	Silent     []denyEntry
}

func publishDenied(subjects ...string) []denyEntry {
	return lo.Map(subjects, func(subject string, _ int) denyEntry {
		return denyEntry{
			List:    publishList,
			Subject: subject,
		}
	})
}

func subscribeDenied(subjects ...string) []denyEntry {
	return lo.Map(subjects, func(subject string, _ int) denyEntry {
		return denyEntry{
			List:    subscribeList,
			Subject: subject,
		}
	})
}

func roleGuardsOf(t *testing.T, name string) func(natsjs.ProbeScope) []natsjs.ProbeTarget {
	t.Helper()
	guards, err := rights.RoleGuards(name)
	if err != nil {
		t.Fatalf("RoleGuards(%q): %v", name, err)
	}
	return guards
}

func denyEntries(granted natsjstest.Rights) []denyEntry {
	return slices.Concat(publishDenied(granted.PublishDeny...), subscribeDenied(granted.SubscribeDeny...))
}

func coveredByOther(entries []denyEntry) []denyEntry {
	return lo.Filter(entries, func(entry denyEntry, _ int) bool {
		return slices.ContainsFunc(entries, func(other denyEntry) bool {
			return other != entry && other.List == entry.List && server.SubjectMatchesFilter(entry.Subject, other.Subject)
		})
	})
}

func droppingRights(clientName string) (natsjstest.Rights, bool) {
	base, rest, dropping := strings.Cut(clientName, dropMarker)
	if !dropping {
		return rightsByClientName(clientName)
	}
	drop, link, _ := strings.Cut(rest, linkSeparator)
	at, err := strconv.Atoi(drop)
	granted, known := rightsByClientName(base + linkSeparator + link)
	if err != nil || !known {
		return natsjstest.Rights{}, false
	}
	return natsjstest.Rights{
		PublishDeny:    lo.Without(granted.PublishDeny, droppedFrom(granted.PublishDeny, at)...),
		SubscribeAllow: granted.SubscribeAllow,
		SubscribeDeny:  lo.Without(granted.SubscribeDeny, droppedFrom(granted.SubscribeDeny, at-len(granted.PublishDeny))...),
	}, true
}

func droppedFrom(list []string, at int) []string {
	if at < 0 || at >= len(list) {
		return nil
	}
	return list[at : at+1]
}

func dialAs(t *testing.T, cluster *natsjstest.Cluster, user, instance string) *natsjs.Conn {
	t.Helper()
	setup := natsSetup(t, user, cluster.URLs()...)
	setup.Instance = instance
	return natsunittest.Dial(t, setup.connOptions(clock.System{}, nil))
}

func probed(t *testing.T, link *natsjs.Link, guards func(natsjs.ProbeScope) []natsjs.ProbeTarget) natsjs.WriteProbe {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natsjs.ProbeBudget)
	defer cancel()
	probe, err := natsjs.ProbeLink(ctx, link, guards)
	if len(probe.Open) == 0 && err != nil {
		t.Fatalf("probe %s: %v", link.Role, err)
	}
	return probe
}

func userInfoName(t *testing.T, link *natsjs.Link) string {
	t.Helper()
	reply, err := link.NATS.RequestWithContext(t.Context(), userInfoRequest, nil)
	if err != nil {
		t.Fatalf("request %s: %v", userInfoRequest, err)
	}
	var info struct {
		Data struct {
			User string `json:"user"`
		} `json:"data"`
	}
	if err := json.Unmarshal(reply.Data, &info); err != nil {
		t.Fatalf("decode %s: %v", userInfoRequest, err)
	}
	return info.Data.User
}

func TestEveryUsersGuardsCatchEachDroppedDeny(t *testing.T) {
	type args struct {
		user   string
		guards func(natsjs.ProbeScope) []natsjs.ProbeTarget
	}
	type want struct {
		covered []denyEntry
		silent  []denyEntry
	}
	unguardedSubscribe := subscribeDenied("$JS.API.>", "$JS.TOKENS.>")
	tokenWrites := []string{
		"$JS.API.STREAM.DELETE.KV_ingest_tokens",
		"$JS.API.STREAM.UPDATE.KV_ingest_tokens",
		"$JS.API.STREAM.CREATE.KV_ingest_tokens",
		"$JS.API.STREAM.RESTORE.KV_ingest_tokens",
		"$JS.API.STREAM.MSG.DELETE.KV_ingest_tokens",
	}
	bucketCleanups := []string{
		"$JS.API.CONSUMER.DELETE.DLQ.*",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.CONSUMER.DELETE.KV_leases.*",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
		"$JS.API.CONSUMER.DELETE.KV_checkpoint_pointers.*",
	}
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "provisioner",
			args: args{
				user:   rights.ProvisionerName,
				guards: rights.ProvisionerGuards,
			},
			want: want{
				silent: unguardedSubscribe,
			},
		},
		{
			name: "tokens",
			args: args{
				user:   rights.TokensName,
				guards: rights.TokensGuards,
			},
		},
		{
			name: "ingester",
			args: args{
				user:   rights.IngesterName,
				guards: roleGuardsOf(t, rights.IngesterName),
			},
			want: want{
				covered: publishDenied(slices.Concat(
					tokenWrites[:1],
					[]string{"$JS.API.STREAM.PURGE.KV_ingest_tokens"},
					tokenWrites[1:],
					[]string{"$JS.API.STREAM.PURGE.DLQ"},
					bucketCleanups,
				)...),
				silent: unguardedSubscribe,
			},
		},
		{
			name: "processor",
			args: args{
				user:   rights.ProcessorName,
				guards: roleGuardsOf(t, rights.ProcessorName),
			},
			want: want{
				covered: publishDenied(tokenWrites...),
				silent:  unguardedSubscribe,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, clusterNodes, natsjstest.WithAuth(natsjstest.NamedAuth{
				RightsOf: droppingRights,
			}))
			granted, _ := rightstest.Of(tt.args.user)
			entries := denyEntries(granted)
			instance := tt.args.user + instanceSuffix
			clean := dialAs(t, cluster, tt.args.user, instance).Control

			got := droppedDeny{
				User:       userInfoName(t, clean),
				CleanOpens: probed(t, clean, tt.args.guards).Open,
				Covered:    coveredByOther(entries),
			}
			for at, entry := range entries {
				if slices.Contains(got.Covered, entry) {
					continue
				}
				dropped := dialAs(t, cluster, tt.args.user, instance+dropMarker+strconv.Itoa(at)).Control
				if len(probed(t, dropped, tt.args.guards).Open) == 0 {
					got.Silent = append(got.Silent, entry)
				}
			}

			difftest.Assert(t, "pair", droppedDeny{
				User:    instance + linkSeparator + controlLink,
				Covered: tt.want.covered,
				Silent:  tt.want.silent,
			}, got)
		})
	}
}
