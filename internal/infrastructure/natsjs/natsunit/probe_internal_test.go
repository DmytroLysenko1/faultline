package natsunit

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	purgeTokenStream   = "$JS.API.STREAM.PURGE.KV_ingest_tokens"
	probingStage       = "conn/write_probe"
	notDeniedEvent     = "nats.write_not_denied"
	inboxDeniedEvent   = "nats.inbox_prefix_denied"
	probeUnresolved    = "nats.write_probe_unresolved"
	reconnectedEvent   = "nats.reconnected"
	streamAPIPrefix    = "$JS.API.STREAM."
	tokenKeyPrefix     = "$KV.ingest_tokens."
	userInfoRequest    = "$SYS.REQ.USER.INFO"
	clusterNodes       = 3
	inboxPrefixEnv     = "NATS_INBOX_PREFIX"
	notDeniedText      = "write to a guarded stream is not denied"
	hintWriteNotDenied = "the NATS user of this link may call the listed subjects; its rights must deny them " +
		"(JetStream API calls that change or destroy streams, consumers, messages or the token bucket, " +
		"and server monitoring); take the rights from the generator output (hack/natsaccounts)"
	hintInboxPrefixDenied = "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
		"take the value from the generator output"
	silentProbeHint = "; in a cluster the user needs publish on $SYS.REQ.USER.INFO " +
		"and a subscription on its own inbox; a pod restart repeats the probe"
	unreadScopeHint = "NATS did not name the account of the user of this link; " +
		"the user needs publish on $SYS.REQ.USER.INFO and a subscription on its own inbox; " +
		"a pod restart repeats the probe"
)

type connRun struct {
	Code   rolestack.ExitCode
	Served bool
	Logs   *logtest.Buffer
}

func runConnOnly(t *testing.T, options *natsjs.ConnOptions) connRun {
	t.Helper()
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	conn, _ := connLayerOf(t, options, rights.ProcessorName, life, logtest.Logger(logs))
	stack := rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "the start ended or served", func() bool {
		return len(done) > 0 || life.Served()
	})
	served := life.Served()
	if served {
		notify.Send()
	}
	return connRun{
		Code:   <-done,
		Served: served,
		Logs:   logs,
	}
}

func probedOptions(t *testing.T, url string) *natsjs.ConnOptions {
	t.Helper()
	return rightstest.ConnOptions(t, rights.IngesterName, url)
}

func unreadScopeURL(t *testing.T) string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, rightstest.StartNATS(t, clusterNodes).URLs()[0])
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == userInfoRequest {
			return natsjstest.Answer([]byte(`{}`))
		}
		return natsjstest.Forward()
	})
	return proxy.URL()
}

func openedURL(open rightstest.OpenByClient) func(t *testing.T) string {
	return func(t *testing.T) string {
		return rightstest.StartOpened(t, open).URLs()[0]
	}
}

func TestEveryLinkIsProbed(t *testing.T) {
	tests := []struct {
		name string
		args string
		want []map[string]any
	}{
		{
			name: "publish",
			args: rightstest.PublishLink,
		},
		{
			name: "feed",
			args: rightstest.FeedLink,
		},
		{
			name: "control",
			args: rightstest.ControlLink,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := rightstest.StartOpened(t, rightstest.OpenByClient{
				rightstest.ClientName(rights.IngesterName, tt.args): {purgeTokenStream},
			})

			run := runConnOnly(t, probedOptions(t, cluster.URLs()[0]))

			rolestacktest.AssertCode(t, run.Code, rolestack.ExitConfig, run.Logs)
			difftest.Assert(t, "refusals", []map[string]any{
				{
					"level": logtest.LevelError,
					"stage": probingStage,
					"link":  tt.args,
					"open": []any{
						purgeTokenStream,
					},
					"error": "link " + tt.args + ": probe writes, open [" + purgeTokenStream + "]: " + notDeniedText,
					"hint":  hintWriteNotDenied,
				},
			}, logtest.Picked(run.Logs.All(t, notDeniedEvent), "level", "stage", "link", "open", "error", "hint"))
			difftest.Assert(t, "served", false, run.Served)
		})
	}
}

func TestAnUnresolvedStartProbeExitsWithOne(t *testing.T) {
	silencedSubjects := []string{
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
		"$KV.ingest_tokens.zz-probe",
		"$JS.API.STREAM.CREATE.zz-probe",
		"$JS.API.STREAM.UPDATE.zz-probe",
		"$JS.API.STREAM.DELETE.zz-probe",
		"$JS.API.STREAM.RESTORE.zz-probe",
		"$JS.API.STREAM.MSG.DELETE.zz-probe",
		"$JS.API.STREAM.PURGE.DLQ",
		"$JS.API.STREAM.PURGE.KV_leases",
		"$JS.API.STREAM.PURGE.KV_checkpoint_pointers",
	}
	proxy := rightstest.SilencedProbes(t, rightstest.StartNATS(t, singleNode).URLs()[0])

	run := runConnOnly(t, probedOptions(t, proxy.URL()))

	rolestacktest.AssertCode(t, run.Code, rolestack.ExitFailure, run.Logs)
	difftest.Assert(t, "failures", []map[string]any{
		{
			"level": logtest.LevelError,
			"stage": probingStage,
			"link":  rightstest.PublishLink,
			"error": "link publish: probe writes, unresolved [" + strings.Join(silencedSubjects, " ") + "]: " +
				"write probe unresolved",
			"hint": "NATS did not answer the write probe on this link within " +
				natsjs.ProbeBudget.String() + silentProbeHint,
			"unresolved": lo.ToAnySlice(silencedSubjects),
		},
	}, logtest.Picked(run.Logs.All(t, probeUnresolved), "level", "stage", "link", "error", "hint", "unresolved"))
	logtest.AssertNoLine(t, run.Logs, notDeniedEvent)
	logtest.AssertNoLine(t, run.Logs, rolestack.EventStartFailed)
}

func TestAnUnreadableScopeExitsWithOneAndNamesTheAccountRead(t *testing.T) {
	run := runConnOnly(t, probedOptions(t, unreadScopeURL(t)))

	rolestacktest.AssertCode(t, run.Code, rolestack.ExitFailure, run.Logs)
	difftest.Assert(t, "failures", []map[string]any{
		{
			"level": logtest.LevelError,
			"stage": probingStage,
			"link":  rightstest.PublishLink,
			"error": "link publish: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
			"hint":  unreadScopeHint,
		},
	}, logtest.Picked(run.Logs.All(t, probeUnresolved), "level", "stage", "link", "error", "hint", "unresolved"))
	logtest.AssertNoLine(t, run.Logs, notDeniedEvent)
}

func TestASignalDuringTheStartProbeLogsNoUnresolvedLink(t *testing.T) {
	proxy := natsjstest.StartProxy(t, rightstest.StartNATS(t, singleNode).URLs()[0])
	notify := signaltest.NewNotify()
	proxy.SilenceWhere(natsjstest.Prefixed(streamAPIPrefix), notify.Send)
	logs := &logtest.Buffer{}
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	conn, _ := connLayerOf(t, probedOptions(t, proxy.URL()), rights.ProcessorName, life, logtest.Logger(logs))
	stack := rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}, life, logtest.Logger(logs))

	done := rolestacktest.Start(t, stack, notify.Context)

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", probingStage, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, logs, probeUnresolved)
}

func TestAStopDuringAHangingProbeEndsWithinTheProbeBudget(t *testing.T) {
	cluster := rightstest.StartNATS(t, singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	conn, _ := connLayerOf(t, probedOptions(t, proxy.URL()), rights.ProcessorName, life, logtest.Logger(logs))
	stack := rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn},
	}, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, stack, notify.Context)
	waittest.Eventually(t, "serving", life.Served)
	proxy.Silence(streamAPIPrefix, tokenKeyPrefix)

	cluster.Stop(0)
	cluster.Restart(0)
	waittest.Eventually(t, "a reconnect", logtest.LineWith(t, logs, reconnectedEvent, "level", logtest.LevelInfo))
	stopAt := time.Now()
	notify.Send()
	code := <-done

	rolestacktest.AssertCode(t, code, rolestack.ExitOK, logs)
	if elapsed := time.Since(stopAt); elapsed >= natsjs.ProbeBudget {
		t.Errorf("stop took %v, want the hanging probe cancelled within %v", elapsed, natsjs.ProbeBudget)
	}
}

func TestALaterProbeNamesTheLinkAndWhatItFound(t *testing.T) {
	type args struct {
		url         func(t *testing.T) string
		inboxPrefix string
		event       string
		keys        []string
	}
	tests := []struct {
		name string
		args args
		want []map[string]any
	}{
		{
			name: "a lost inbox",
			args: args{
				url:         openedURL(nil),
				inboxPrefix: "_INBOX.processor",
				event:       inboxDeniedEvent,
				keys: []string{
					"level",
					"link",
					"prefix",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level":  logtest.LevelError,
					"link":   rightstest.FeedLink,
					"prefix": "_INBOX.processor",
					"hint":   hintInboxPrefixDenied,
				},
			},
		},
		{
			name: "an open write",
			args: args{
				url:         openedURL(rightstest.EveryLinkOpens(rights.IngesterName, purgeTokenStream)),
				inboxPrefix: natsjs.RoleInboxPrefix(rights.IngesterName),
				event:       notDeniedEvent,
				keys: []string{
					"level",
					"link",
					"open",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level": logtest.LevelError,
					"link":  rightstest.FeedLink,
					"open": []any{
						purgeTokenStream,
					},
					"hint": hintWriteNotDenied,
				},
			},
		},
		{
			name: "an unread account",
			args: args{
				url:         unreadScopeURL,
				inboxPrefix: natsjs.RoleInboxPrefix(rights.IngesterName),
				event:       probeUnresolved,
				keys: []string{
					"level",
					"stage",
					"link",
					"error",
					"hint",
				},
			},
			want: []map[string]any{
				{
					"level": logtest.LevelWarn,
					"stage": probingStage,
					"link":  rightstest.FeedLink,
					"error": "link feed: probe writes: probe scope: $SYS.REQ.USER.INFO: user info names no account",
					"hint":  unreadScopeHint,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := probedOptions(t, tt.args.url(t))
			options.InboxPrefix = tt.args.inboxPrefix
			logs := &logtest.Buffer{}
			settings := natsunittest.Settings(t, options)
			unit := newConns(&ConnConfig{
				NATS:           settings,
				InboxPrefixEnv: inboxPrefixEnv,
				Clock:          clock.System{},
				Logger:         logtest.Logger(logs),
			}, rolestack.NewLifecycle(logtest.Logger(logs)))
			unit.conn = natsunittest.DialSettings(t, settings.WithLogger(logtest.Logger(logs)))
			unit.guards = rightstest.RoleGuards(t, rights.ProcessorName)

			unit.guardLink(t.Context(), unit.conn.Feed)

			if diff := cmp.Diff(tt.want, logtest.Picked(logs.All(t, tt.args.event), tt.args.keys...)); diff != "" {
				t.Errorf("%s lines (-want +got):\n%s", tt.args.event, diff)
			}
		})
	}
}

func TestEveryGuardedFamilyOpenToARoleExitsWithTwo(t *testing.T) {
	tests := []struct {
		name string
		args string
		want rolestack.ExitCode
	}{
		{
			name: "a publish into the inboxes",
			args: natsjs.InboxDeny,
			want: rolestack.ExitConfig,
		},
		{
			name: "a stream create",
			args: natsjs.StreamWriteDeny()[0],
			want: rolestack.ExitConfig,
		},
		{
			name: "an account monitor request",
			args: natsjs.MonitorDeny()[0],
			want: rolestack.ExitConfig,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := rightstest.StartOpened(t, rightstest.EveryLinkOpens(rights.IngesterName, tt.args))

			run := runConnOnly(t, probedOptions(t, cluster.URLs()[0]))

			rolestacktest.AssertCode(t, run.Code, tt.want, run.Logs)
			difftest.Assert(t, "served", false, run.Served)
		})
	}
}
