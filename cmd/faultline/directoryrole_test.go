package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	tokenStream          = "KV_" + tokens.Bucket
	driftedMaxAge        = time.Hour
	driftExitWithin      = 30 * time.Second
	strangerTokenID      = "strangerid22"
	defaultTenantTokenID = "defaultuser2"
	shopTenant           = "shop"
)

func TestIngesterWaitsForTheTokenBucket(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup, api, _ := ingesterOn(t, cluster.URLs())
	notify, done, life := launchIngester(t, setup, logs)
	waittest.Eventually(
		t,
		"waiting for the tokens",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingTokens)),
	)
	difftest.Assert(t, "health and readiness while waiting", []int{http.StatusOK, http.StatusServiceUnavailable}, []int{
		statusOf(t, api, healthPath),
		statusOf(t, api, readyPath),
	})

	createTokenBucket(t, cluster.URLs()...)
	waittest.Eventually(t, "serving", life.Served)
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	want := []string{
		"starting", "connecting", "waiting_tokens", "serving", "draining", rolestacktest.TimelineFinalStats, "stopped",
	}
	difftest.Assert(t, "timeline", want, rolestacktest.Timeline(t, logs))
	waited, _ := lo.Find(logs.All(t, rolestack.EventState), func(record map[string]any) bool {
		return record["state"] == string(rolestack.StateWaitingTokens)
	})
	difftest.Assert(t, "wait reason", string(tokensunit.ReasonBucketMissing), waited["reason"])
	warnings := logs.All(t, tokensunit.EventTokenWaitPrefix+string(tokensunit.ReasonBucketMissing))
	difftest.Assert(t, "warned once", 1, len(warnings))
}

func TestASignalWhileWaitingForTheTokenBucketExitsZero(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup, _, _ := ingesterOn(t, cluster.URLs())
	notify, done, _ := launchIngester(t, setup, logs)
	waittest.Eventually(
		t,
		"waiting for the tokens",
		logtest.LineWith(t, logs, rolestack.EventState, "state", string(rolestack.StateWaitingTokens)),
	)

	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	difftest.Assert(t, "canceled stage", tokensunit.StageAwaitTokens, logs.Event(t, rolestack.EventStartCanceled)["stage"])
	logtest.AssertNoLine(t, logs, rolestack.EventLayerStopFailed)
}

func TestIngesterExitsOnABucketThatInjectsGrants(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	createTokenBucket(t, cluster.URLs()...)
	driftTokenBucket(t, cluster.URLs()[0])
	logs := &logtest.Buffer{}
	setup, _, _ := ingesterOn(t, cluster.URLs())
	_, done, _ := launchIngester(t, setup, logs)

	select {
	case code := <-done:
		rolestacktest.AssertCode(t, code, rolestack.ExitFailure, logs)
	case <-time.After(driftExitWithin):
		t.Fatalf("the ingester kept waiting %s on a bucket that injects grants", driftExitWithin)
	}
	failed := logs.Event(t, rolestack.EventStartFailed)
	difftest.Assert(
		t,
		"failed stage and hint",
		[]any{tokensunit.StageAwaitTokens, tokens.Hint(tokens.ErrBucketDrift)},
		[]any{failed["stage"], failed["hint"]},
	)
}

func driftTokenBucket(t *testing.T, url string) {
	t.Helper()
	natsjstest.EditStream(t, url, tokenStream, func(config *jetstream.StreamConfig) {
		config.MaxAge = driftedMaxAge
	})
}

func TestOnlyAGrantedTokenIsAcceptedByTheIngester(t *testing.T) {
	cluster := startNATS(t, singleNATSNode)
	ensureStreams(t, cluster.URLs()...)
	logs := &logtest.Buffer{}
	setup, _, otlpAddress := ingesterOn(t, cluster.URLs())
	setup.Journal.Tenant = shopTenant
	grantToken(t, tokenWith(defaultTenantTokenID), defaultTenant, cluster.URLs()...)
	notify, done, life := serveIngester(t, setup, logs)
	waittest.Eventually(t, "serving", life.Served)

	got := []codes.Code{
		exportOnce(t, otlpAddress, otlptest.WithTestToken()),
		exportOnce(t, otlpAddress),
		exportOnce(t, otlpAddress, otlptest.WithToken(tokenWith(strangerTokenID))),
		exportOnce(t, otlpAddress, otlptest.WithToken(tokenWith(defaultTenantTokenID))),
	}

	notify.Send()
	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
	want := []codes.Code{
		codes.OK,
		codes.Unauthenticated,
		codes.Unauthenticated,
		codes.Unauthenticated,
	}
	difftest.Assert(t, "granted, missing, unknown, another tenant", want, got)
	final := logs.All(t, rolestack.EventPipelineStats)
	auth, found := final[len(final)-1]["auth"].(map[string]any)
	if !found {
		t.Fatalf("the final pipeline.stats has no auth group: %v", final[len(final)-1])
	}
	rejected, _ := auth["rejected"].(map[string]any)
	grants, _ := auth["tokens"].(map[string]any)
	difftest.Assert(t, "accepted, missing, unknown, tenant and grants", []any{
		float64(1),
		float64(1),
		float64(1),
		float64(1),
		float64(2),
	}, []any{
		auth["accepted"],
		auth["missing"],
		rejected["unknown"],
		rejected["tenant"],
		grants["grants"],
	})
}

func tokenWith(id string) string {
	return credential.Prefix + id + otlptest.Token[len(credential.Prefix)+len(id):]
}

func exportOnce(t *testing.T, address string, options ...grpc.DialOption) codes.Code {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address,
		append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, options...)...,
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	}()
	_, err = ptraceotlp.NewGRPCClient(conn).Export(t.Context(), callRequest(1))
	return status.Code(err)
}
