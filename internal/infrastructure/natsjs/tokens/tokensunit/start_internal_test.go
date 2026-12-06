package tokensunit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	singleNode       = 1
	singleReplica    = 1
	shortRetry       = 50 * time.Millisecond
	startWithin      = 10 * time.Second
	bucketMissingLog = EventTokenWaitPrefix + string(ReasonBucketMissing)
	tokensGroupKey   = "tokens"
	grantsKey        = "grants"
)

type fixedConn struct {
	conn *natsjs.Conn
}

func (f fixedConn) Conn() *natsjs.Conn {
	return f.conn
}

type started struct {
	BucketMissingWarns int
	StartErr           error
	Authenticated      bool
	Group              string
	Grants             string
	StopErr            error
}

func TestTheDirectoryWaitsForTheBucketThenServesAndStopsItsRefresh(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	layer, guard := ingesterGuard(t, url, logs)
	sup := rolestacktest.Idle()
	t.Cleanup(func() {
		t.Log(logs.String())
	})
	done := make(chan error, 1)
	go func() {
		done <- guard.Start(t.Context(), sup)
	}()
	waittest.Eventually(t, "the bucket wait is logged", func() bool {
		select {
		case err := <-done:
			t.Fatalf("Start ended before the bucket: %v\n%s", err, logs.String())
		default:
		}
		return len(logs.All(t, bucketMissingLog)) > 0
	})
	initBucket(t, url)
	startErr := awaitStart(t, done)

	authenticator, authErr := guard.Authenticator()
	group := guard.TokensGroup(t.Context())
	stopCtx, cancel := context.WithTimeout(t.Context(), layer.StopBudget)
	defer cancel()
	got := started{
		BucketMissingWarns: len(logs.All(t, bucketMissingLog)),
		StartErr:           startErr,
		Authenticated:      authenticator != nil && authErr == nil,
		Group:              group.Key,
		Grants:             logtest.AttrValue(group.Value.Group(), grantsKey),
		StopErr:            guard.Stop(stopCtx),
	}

	difftest.Assert(t, "start, serve and stop", started{
		BucketMissingWarns: 1,
		Authenticated:      true,
		Group:              tokensGroupKey,
		Grants:             "0",
	}, got)
}

func TestTheDirectoryStartFailsItsAwaitStage(t *testing.T) {
	tests := []struct {
		name    string
		args    func(guard *Guard) context.Context
		wantErr error
	}{
		{
			name: "options the directory refuses end the wait at once",
			args: func(guard *Guard) context.Context {
				guard.Options.RetryEvery = 0
				return t.Context()
			},
			wantErr: tokens.ErrInvalidOptions,
		},
		{
			name: "a stop while the bucket is missing ends the wait",
			args: func(*Guard) context.Context {
				ctx, cancel := context.WithTimeout(t.Context(), shortRetry/2)
				t.Cleanup(cancel)
				return ctx
			},
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			_, guard := ingesterGuard(t, url, &logtest.Buffer{})
			ctx := tt.args(guard)

			err := guard.Start(ctx, rolestacktest.Idle())

			stage, staged := errors.AsType[*rolestack.StageError](err)
			if !staged || !errors.Is(err, tt.wantErr) {
				t.Fatalf("Start = %v, want a staged %v", err, tt.wantErr)
			}
			_, authErr := guard.Authenticator()
			difftest.Assert(t, "stage and no authenticator", []any{StageAwaitTokens, true}, []any{
				stage.Stage,
				errors.Is(authErr, ErrNotStarted),
			})
		})
	}
}

func TestADriftedBucketFailsTheAwaitStageWithTheReconcileHint(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	initBucket(t, url)
	natsjstest.EditStream(t, url, "KV_"+tokens.Bucket, func(config *jetstream.StreamConfig) {
		config.MaxAge = time.Hour
	})
	_, guard := ingesterGuard(t, url, &logtest.Buffer{})

	err := guard.Start(t.Context(), rolestacktest.Idle())

	stage, staged := errors.AsType[*rolestack.StageError](err)
	if !staged || !errors.Is(err, tokens.ErrBucketDrift) {
		t.Fatalf("Start = %v, want a staged %v", err, tokens.ErrBucketDrift)
	}
	difftest.Assert(t, "stage and hint", []string{
		StageAwaitTokens,
		"run faultline tokens init to reconcile the token bucket; " +
			"if it reports that the bucket needs recreating, follow the runbook Tokens / recreate the bucket",
	}, []string{stage.Stage, stage.Hint})
}

func ingesterGuard(t *testing.T, url string, logs *logtest.Buffer) (rolestack.Layer, *Guard) {
	t.Helper()
	logger := logtest.Logger(logs)
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.IngesterName, url))
	layer, guard := DirectoryLayer(fixedConn{
		conn: conn,
	}, &Config{
		Tenant:    testTenant,
		APIPrefix: natsjs.LocalAPIPrefix,
		Clock:     clock.System{},
		Logger:    logger,
	}, rolestack.NewLifecycle(logger))
	guard.Options.RetryEvery = shortRetry
	return layer, guard
}

func initBucket(t *testing.T, url string) {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.TokensName, url))
	if _, err := tokens.InitBucket(t.Context(), conn, singleReplica, clock.System{}); err != nil {
		t.Fatalf("InitBucket: %v", err)
	}
}

func awaitStart(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(startWithin):
		t.Fatalf("Start did not return within %s", startWithin)
		return nil
	}
}
