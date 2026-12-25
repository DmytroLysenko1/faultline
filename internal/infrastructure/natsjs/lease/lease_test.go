package lease_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease/leasetest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
)

const (
	fastTTL        = 6 * time.Second
	fastLost       = time.Second
	fastStep       = 200 * time.Millisecond
	fastElection   = 400 * time.Millisecond
	connectTimeout = 2 * time.Second
	heldWindow     = 2 * time.Second
	afterTheTTL    = fastTTL + time.Second
	shortBucket    = 3 * time.Second
	longBucket     = 9 * time.Second
	singleNode     = 1
	threeNodes     = 3
	threeReplicas  = 3
	onePartition   = 1
	oneReplica     = 1
	testMaxBytes   = 1 << 30
	testWindow     = 5 * time.Minute
	attemptsPerTTL = 30
	firstVersion   = 1
	keyHistory     = 1
	first          = "processor-a"
	second         = "processor-b"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func fastOptions(instance string, replicas int) *lease.Options {
	return lease.WithElectionBudget(&lease.Options{
		Clock: clock.System{},
		Topology: natsjs.Topology{
			Partitions:           onePartition,
			Replicas:             replicas,
			MaxBytesPerPartition: testMaxBytes,
			DuplicateWindow:      testWindow,
			Compression:          natsjs.CompressionNone,
			ConfigVersion:        firstVersion,
		},
		Instance:    instance,
		TTL:         fastTTL,
		RenewEvery:  fastStep,
		RetryEvery:  fastStep,
		AttemptTime: fastStep,
		LostAfter:   fastLost,
		Logger:      slog.New(slog.DiscardHandler),
	}, fastElection)
}

func provisionedFast(t *testing.T, conn *natsjs.Conn, instance string, replicas int) *lease.Options {
	t.Helper()
	options := fastOptions(instance, replicas)
	if err := lease.Provision(t.Context(), conn, options); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	return options
}

func dial(t *testing.T, cluster *natsjstest.Cluster) *natsjs.Conn {
	t.Helper()
	conn := natsunittest.Dial(t, &natsjs.ConnOptions{
		URLs:           cluster.URLs(),
		CredsFile:      natsjstest.WriteCreds(t),
		Name:           "lease-test",
		ConnectTimeout: connectTimeout,
		Clock:          clock.System{},
	})
	return conn
}

func acquire(t *testing.T, conn *natsjs.Conn, instance string) *lease.Lease {
	t.Helper()
	return acquireReplicated(t, conn, instance, oneReplica)
}

func acquireReplicated(t *testing.T, conn *natsjs.Conn, instance string, replicas int) *lease.Lease {
	t.Helper()
	return acquireWith(t, conn, provisionedFast(t, conn, instance, replicas))
}

func acquireWith(t *testing.T, conn *natsjs.Conn, options *lease.Options) *lease.Lease {
	t.Helper()
	held, _, err := lease.Acquire(t.Context(), conn, options)
	if err != nil {
		t.Fatalf("Acquire %s: %v", options.Instance, err)
	}
	return held
}

type acquired struct {
	lease *lease.Lease
	err   error
}

func acquiringReplicated(t *testing.T, conn *natsjs.Conn, instance string, replicas int) <-chan acquired {
	t.Helper()
	done := make(chan acquired, 1)
	options := provisionedFast(t, conn, instance, replicas)
	go func() {
		held, _, err := lease.Acquire(t.Context(), conn, options)
		done <- acquired{lease: held, err: err}
	}()
	return done
}

func renewing(t *testing.T, held *lease.Lease) (stop func() error, returned <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- held.Run(ctx) }()
	t.Cleanup(cancel)
	return func() error {
		cancel()
		return <-done
	}, done
}

func holderOf(t *testing.T, js jetstream.JetStream) string {
	t.Helper()
	holder, _ := leasetest.FirstKeyHolder(t, js)
	instance, _, _ := strings.Cut(holder, "/")
	return instance
}

func TestASecondProcessorGetsThePartitionOnlyAfterTheFirstReleasesIt(t *testing.T) {
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(fmt.Sprintf("nodes=%d", nodes), func(t *testing.T) {
			cluster := natsjstest.Start(t, nodes)
			held := acquireReplicated(t, dial(t, cluster), first, nodes)
			stop, _ := renewing(t, held)
			waiting := acquiringReplicated(t, dial(t, cluster), second, nodes)

			select {
			case got := <-waiting:
				t.Fatalf("second processor acquired a held partition: %v", got.err)
			case <-time.After(heldWindow):
			}
			if err := stop(); err != nil {
				t.Fatalf("release: %v", err)
			}
			got := <-waiting

			if got.err != nil {
				t.Fatalf("Acquire after the release: %v", got.err)
			}
			if got.lease.Epoch <= held.Epoch || held.Valid() {
				t.Errorf("epochs %d then %d, first still valid %t; want a higher epoch and the first invalid",
					held.Epoch, got.lease.Epoch, held.Valid())
			}
			if holder := holderOf(t, natsjstest.JetStream(t, cluster.URLs()[0])); holder != second {
				t.Errorf("key held by %q, want %q", holder, second)
			}
		})
	}
}

func TestAKilledHolderIsTakenOverOnceItsKeyExpiresAndItsLateReleaseLeavesTheNewKey(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	conn := dial(t, cluster)
	options := provisionedFast(t, conn, first, oneReplica)
	beforeTheKey := time.Now()
	killed := acquireWith(t, conn, options)

	taken := acquire(t, dial(t, cluster), second)
	waited := time.Since(beforeTheKey)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	lateRelease := killed.Run(ctx)

	if waited < fastTTL || taken.Epoch <= killed.Epoch {
		t.Errorf("taken over after %s with epoch %d over %d, want after the TTL %s with a higher epoch", waited,
			taken.Epoch, killed.Epoch, fastTTL)
	}
	if lateRelease != nil || killed.Stats().ReleaseFailures != 1 {
		t.Errorf("late release = %v with %d release failures, want nil and the refused delete counted",
			lateRelease, killed.Stats().ReleaseFailures)
	}
	if holder := holderOf(t, natsjstest.JetStream(t, cluster.URLs()[0])); holder != second {
		t.Errorf("key held by %q after the late release, want %q", holder, second)
	}
}

func TestARenewedKeyExpiresTheTTLAfterItsLastRenewal(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	cut := dial(t, cluster)
	held := acquire(t, cut, first)
	writes := leasetest.WatchFirstKey(t, js)
	_, returned := renewing(t, held)
	time.Sleep(afterTheTTL)
	stillHeld := holderOf(t, js)

	cut.Control.NATS.Close()
	taken := acquire(t, dial(t, cluster), second)
	expired := keyAgeAtTakeover(t, writes)

	if stillHeld != first {
		t.Errorf("after the TTL the key is held by %q, want the renewing %q", stillHeld, first)
	}
	if kept := shapeOf(t, js).MaxAge; kept != fastTTL || expired < fastTTL || taken.Epoch <= held.Epoch {
		t.Errorf("keys kept for %s, taken over %s after the last renewal with epoch %d over %d; want both the TTL %s", kept,
			expired, taken.Epoch, held.Epoch, fastTTL)
	}
	if err := <-returned; !errors.Is(err, ownership.ErrLeaseLost) {
		t.Errorf("Run of the cut holder = %v, want ErrLeaseLost", err)
	}
}

func keyAgeAtTakeover(t *testing.T, writes jetstream.KeyWatcher) time.Duration {
	t.Helper()
	var renewed time.Time
	watching, cancel := context.WithTimeout(t.Context(), natsjstest.SettleWithin)
	defer cancel()
	for {
		select {
		case entry, open := <-writes.Updates():
			if !open {
				t.Fatal("the watch ended before the takeover")
			}
			if strings.HasPrefix(string(entry.Value()), second) {
				return entry.Created().Sub(renewed)
			}
			renewed = entry.Created()
		case <-watching.Done():
			t.Fatalf("the watch showed no takeover by %s within %s", second, natsjstest.SettleWithin)
		}
	}
}

func TestADeletedBucketLosesTheLeaseAtTheTTL(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	held := acquire(t, dial(t, cluster), first)
	_, returned := renewing(t, held)

	if err := natsjstest.JetStream(t, cluster.URLs()[0]).DeleteKeyValue(t.Context(), lease.Bucket); err != nil {
		t.Fatalf("delete the lease bucket: %v", err)
	}
	deleted := held.Stats()
	err := <-returned

	lost := held.Stats()
	if !errors.Is(err, ownership.ErrLeaseLost) || lost.RenewAge < fastTTL {
		t.Errorf("Run = %v %s after the last renewal, want ErrLeaseLost at the TTL %s", err, lost.RenewAge, fastTTL)
	}
	if attempts := lost.RenewFailures - deleted.RenewFailures; attempts > attemptsPerTTL {
		t.Errorf("%d renewals tried without the bucket, one every %s; want at most the %d of one TTL", attempts, fastStep,
			attemptsPerTTL)
	}
	if held.Valid() {
		t.Error("a lost lease is still valid")
	}
}

type bucketShape struct {
	Storage jetstream.StorageType
	MaxAge  time.Duration
	History int64
}

func TestAnAcquireRefusesABucketThatIsNotTheProvisionedShape(t *testing.T) {
	tests := []struct {
		Name     string
		Nodes    int
		Replicas int
		Args     *jetstream.KeyValueConfig
		Want     bucketShape
		WantErr  error
	}{
		{Name: "a bucket with other replicas is refused", Nodes: threeNodes, Replicas: threeReplicas,
			Args: &jetstream.KeyValueConfig{Bucket: lease.Bucket, TTL: fastTTL, History: keyHistory,
				Storage: jetstream.FileStorage, Replicas: oneReplica},
			Want:    bucketShape{Storage: jetstream.FileStorage, MaxAge: fastTTL, History: keyHistory},
			WantErr: lease.ErrBucketDrift},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			cluster := natsjstest.Start(t, tt.Nodes)
			js := natsjstest.JetStream(t, cluster.URLs()[0])
			if _, err := js.CreateKeyValue(t.Context(), *tt.Args); err != nil {
				t.Fatalf("prepare the bucket: %v", err)
			}

			_, _, err := lease.Acquire(t.Context(), dial(t, cluster), fastOptions(first, tt.Replicas))

			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("Acquire = %v, want %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(tt.Want, shapeOf(t, js)); diff != "" {
				t.Errorf("bucket (-want +got):\n%s", diff)
			}
		})
	}
}

func shapeOf(t *testing.T, js jetstream.JetStream) bucketShape {
	t.Helper()
	status, err := leasetest.Bucket(t, js).Status(t.Context())
	if err != nil {
		t.Fatalf("bucket status: %v", err)
	}
	return bucketShape{Storage: status.Config().Storage, MaxAge: status.TTL(), History: status.History()}
}

func TestAcquireRefusesInvalidOptionsBeforeTouchingNATS(t *testing.T) {
	tests := []struct {
		name    string
		args    func(o *lease.Options)
		wantErr error
	}{
		{
			name: "no instance",
			args: func(o *lease.Options) {
				o.Instance = ""
			},
			wantErr: lease.ErrInvalidOptions,
		},
		{
			name: "no clock",
			args: func(o *lease.Options) {
				o.Clock = nil
			},
			wantErr: lease.ErrInvalidOptions,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := fastOptions(first, oneReplica)
			tt.args(options)

			held, _, err := lease.Acquire(t.Context(), nil, options)

			if !errors.Is(err, tt.wantErr) || held != nil {
				t.Errorf("Acquire = %v, %v; want %v and no lease", held, err, tt.wantErr)
			}
		})
	}
}
