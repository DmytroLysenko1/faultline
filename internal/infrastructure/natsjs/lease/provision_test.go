package lease_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	longerRatio     = 1.5
	fullVolumeBytes = 1 << 20
	fillingStream   = "FILLS_THE_VOLUME"
	leaseStream     = natsjs.KVStreamPrefix + lease.Bucket
	readsPastALook  = 5

	replicasOfACluster       = 3
	codeReplicasNeedACluster = jetstream.ErrorCode(10074)
)

func provisionLease(t *testing.T, conn *natsjs.Conn, options *lease.Options) {
	t.Helper()
	if err := lease.Provision(t.Context(), conn, options); err != nil {
		t.Fatalf("Provision: %v", err)
	}
}

func TestProvisionSetsTheLeaseTTL(t *testing.T) {
	tests := []struct {
		name string
		args *jetstream.KeyValueConfig
		want bucketShape
	}{
		{
			name: "created when missing",
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  fastTTL,
				History: keyHistory,
			},
		},
		{
			name: "a longer max age shrinks to the TTL",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     longBucket,
				History: keyHistory,
				Storage: jetstream.FileStorage,
			},
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  fastTTL,
				History: keyHistory,
			},
		},
		{
			name: "a shorter max age grows to the TTL",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     shortBucket,
				History: keyHistory,
				Storage: jetstream.FileStorage,
			},
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  fastTTL,
				History: keyHistory,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode)
			js := natsjstest.JetStream(t, cluster.URLs()[0])
			if tt.args != nil {
				if _, err := js.CreateKeyValue(t.Context(), *tt.args); err != nil {
					t.Fatalf("prepare the bucket: %v", err)
				}
			}

			provisionLease(t, dial(t, cluster), fastOptions(first, oneReplica))

			if diff := cmp.Diff(tt.want, shapeOf(t, js)); diff != "" {
				t.Errorf("bucket (-want +got):\n%s", diff)
			}
		})
	}
}

func TestProvisionShrinksLeaseTTLUnderLiveHolder(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	longLived := fastOptions(first, oneReplica)
	longLived.TTL = longBucket
	provisionLease(t, dial(t, cluster), longLived)
	held, _, err := lease.Acquire(t.Context(), dial(t, cluster), longLived)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	stop, returned := renewing(t, held)

	provisionLease(t, dial(t, cluster), fastOptions(second, oneReplica))
	waiting := acquiringReplicated(t, dial(t, cluster), second, oneReplica)

	select {
	case got := <-waiting:
		t.Fatalf("a second processor took the lease past the shrunk TTL: %v", got.err)
	case err := <-returned:
		t.Fatalf("the holder lost its lease after the TTL shrank: %v", err)
	case <-time.After(afterTheTTL):
	}
	if got := shapeOf(t, js).MaxAge; got != fastTTL || holderOf(t, js) != first || !held.Valid() {
		t.Errorf("max age %s, key held by %q, holder valid %t; want %s, %q, true", got, holderOf(t, js),
			held.Valid(), fastTTL, first)
	}
	if err := stop(); err != nil {
		t.Fatalf("release: %v", err)
	}
	if got := <-waiting; got.err != nil || got.lease.Epoch <= held.Epoch {
		t.Errorf("Acquire after the release = %v, want the lease with a higher epoch", got.err)
	}
}

func TestAProvisionedAcquireOnlyChecksTheBucket(t *testing.T) {
	tests := []struct {
		name      string
		args      *jetstream.KeyValueConfig
		want      bucketShape
		wantNotes []natsjs.Drift
		wantErr   error
	}{
		{
			name: "the TTL provision set",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     fastTTL,
				History: keyHistory,
				Storage: jetstream.FileStorage,
			},
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  fastTTL,
				History: keyHistory,
			},
		},
		{
			name: "a shorter max age",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     shortBucket,
				History: keyHistory,
				Storage: jetstream.FileStorage,
			},
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  shortBucket,
				History: keyHistory,
			},
			wantErr: lease.ErrNotProvisioned,
		},
		{
			name: "a longer max age",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     longBucket,
				History: keyHistory,
				Storage: jetstream.FileStorage,
			},
			want: bucketShape{
				Storage: jetstream.FileStorage,
				MaxAge:  longBucket,
				History: keyHistory,
			},
			wantNotes: []natsjs.Drift{{
				Stream: lease.Bucket,
				Field:  "max_age",
				Want:   "6s",
				Got:    "9s",
				Ratio:  longerRatio,
			}},
		},
		{
			name: "a memory bucket",
			args: &jetstream.KeyValueConfig{
				Bucket:  lease.Bucket,
				TTL:     fastTTL,
				History: keyHistory,
				Storage: jetstream.MemoryStorage,
			},
			want: bucketShape{
				Storage: jetstream.MemoryStorage,
				MaxAge:  fastTTL,
				History: keyHistory,
			},
			wantErr: lease.ErrBucketDrift,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode)
			js := natsjstest.JetStream(t, cluster.URLs()[0])
			if _, err := js.CreateKeyValue(t.Context(), *tt.args); err != nil {
				t.Fatalf("prepare the bucket: %v", err)
			}

			held, notes, err := lease.Acquire(t.Context(), dial(t, cluster), fastOptions(first, oneReplica))

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Acquire = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.wantNotes, notes); diff != "" {
				t.Errorf("notes (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.want, shapeOf(t, js)); diff != "" {
				t.Errorf("bucket (-want +got):\n%s", diff)
			}
			if got := held != nil && holderOf(t, js) == first; got != (tt.wantErr == nil) {
				t.Errorf("held by %q, want the lease held %t", holderOf(t, js), tt.wantErr == nil)
			}
		})
	}
}

func TestAnAcquireThatMustNotCreateTheBucketCreatesNone(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])

	_, _, err := lease.Acquire(t.Context(), dial(t, cluster), fastOptions(first, oneReplica))

	if !errors.Is(err, lease.ErrNotProvisioned) {
		t.Fatalf("Acquire = %v, want %v", err, lease.ErrNotProvisioned)
	}
	if _, err := js.KeyValue(t.Context(), lease.Bucket); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Errorf("lease bucket: err = %v, want it not created", err)
	}
}

func TestAStandbyWaitingOnALongerBucketReportsNoNotes(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	if _, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:  lease.Bucket,
		TTL:     longBucket,
		History: keyHistory,
		Storage: jetstream.FileStorage,
	}); err != nil {
		t.Fatalf("prepare the bucket: %v", err)
	}
	_, holderNotes, err := lease.Acquire(t.Context(), dial(t, cluster), fastOptions(first, oneReplica))
	if err != nil {
		t.Fatalf("holder Acquire: %v", err)
	}
	if len(holderNotes) == 0 {
		t.Fatalf("the holder reported no notes on a bucket longer than its TTL; the standby check would prove nothing")
	}
	waiting, cancel := context.WithTimeout(t.Context(), heldWindow)
	defer cancel()

	held, notes, err := lease.Acquire(waiting, dial(t, cluster), fastOptions(second, oneReplica))

	if held != nil || err == nil {
		t.Fatalf("standby took the lease %s holds: %v", first, err)
	}
	if notes != nil {
		t.Errorf("a standby that holds nothing reported notes %v", notes)
	}
}

func TestProvisionWaitsForALeaseBucketWhoseNameIsTakenBeforeItIsVisible(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)
	js := natsjstest.JetStream(t, cluster.URLs()[0])
	if _, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:  lease.Bucket,
		TTL:     longBucket,
		History: keyHistory,
		Storage: jetstream.FileStorage,
	}); err != nil {
		t.Fatalf("prepare the bucket: %v", err)
	}
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	proxy.Intercept(natsjstest.StreamMissing(leaseStream, readsPastALook))

	provisionLease(t, natsunittest.DialAs(t, proxy.URL(), natsjstest.WriteCreds(t), first), fastOptions(first, oneReplica))

	difftest.Assert(t, "max age", fastTTL, shapeOf(t, js).MaxAge)
}

func TestAProvisionThatCreatedTheLeaseBucketDoesNotOpenItAgain(t *testing.T) {
	proxy := natsjstest.StartProxy(t, natsjstest.Start(t, singleNode).URLs()[0])
	reads := proxy.CountReads(leaseStream)

	provisionLease(t, natsunittest.DialAs(t, proxy.URL(), natsjstest.WriteCreds(t), first), fastOptions(first, oneReplica))

	difftest.Assert(t, "reads of the bucket", int64(1), reads.Load())
}

func TestALeaseBucketNATSRefusesToCreateIsNotProvisioned(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode)

	err := lease.Provision(t.Context(), dial(t, cluster), fastOptions(first, replicasOfACluster))

	if _, created := natsjstest.StreamInfo(t, cluster.URLs()[0], leaseStream); created ||
		!natsjs.HasCode(err, codeReplicasNeedACluster) {
		t.Errorf("Provision = %v, bucket created %t, want the refusal and no bucket", err, created)
	}
}

func TestProvisionTwiceOnAVolumeWithoutRoomLeft(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode, func(options *server.Options) {
		options.JetStreamMaxStore = fullVolumeBytes
	})
	conn := dial(t, cluster)
	provisionLease(t, conn, fastOptions(first, oneReplica))
	_, err := natsjstest.JetStream(t, cluster.URLs()[0]).CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     fillingStream,
		MaxBytes: fullVolumeBytes,
	})
	if err != nil {
		t.Fatalf("fill the volume: %v", err)
	}

	provisionLease(t, conn, fastOptions(first, oneReplica))
}
