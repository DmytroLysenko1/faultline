package tokens

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	wallclock "github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/tenanttest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
)

const (
	connectTimeout = 10 * time.Second
	singleNode     = 1
	threeNodes     = 3
	lostBudget     = 4 * time.Second
	quorumWithin   = 20 * time.Second
	pollEvery      = 100 * time.Millisecond
	metaSettles    = 11 * time.Second
	metaLeaderless = 40 * time.Second
	keptReplicas   = 2

	codeReplicasNeedACluster jetstream.ErrorCode = 10074
)

var (
	errPurgeSucceeded  = errors.New("the bucket leader carried the purge out")
	errRevokeSucceeded = errors.New("the revoke ended without an error")
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type bed struct {
	cluster *natsjstest.Cluster
	conn    *natsjs.Conn
	raw     *nats.Conn
	js      jetstream.JetStream
}

func startBed(t *testing.T, nodes int, configure ...func(*server.Options)) *bed {
	t.Helper()
	cluster := natsjstest.Start(t, nodes, configure...)
	js := natsjstest.JetStream(t, strings.Join(cluster.URLs(), ","))
	return &bed{
		cluster: cluster,
		conn:    dial(t, cluster.URLs()),
		raw:     js.Conn(),
		js:      js,
	}
}

func dial(t *testing.T, urls []string) *natsjs.Conn {
	t.Helper()
	conn := natsunittest.Dial(t, &natsjs.ConnOptions{
		URLs:           urls,
		CredsFile:      natsjstest.WriteCreds(t),
		Name:           "tokens-test",
		ConnectTimeout: connectTimeout,
		Clock:          wallclock.System{},
	})
	return conn
}

func (b *bed) createWith(t *testing.T, replicas int, change func(c *jetstream.StreamConfig)) {
	t.Helper()
	config := desiredConfig(replicas)
	change(&config)
	if _, err := b.js.CreateStream(t.Context(), config); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
}

func (b *bed) stream(t *testing.T) jetstream.Stream {
	t.Helper()
	natsjstest.AwaitStreamLeader(t, b.js, StreamName)
	stream, err := b.js.Stream(t.Context(), StreamName)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	return stream
}

func (b *bed) config(t *testing.T) jetstream.StreamConfig {
	t.Helper()
	return b.stream(t).CachedInfo().Config
}

func (b *bed) store(t *testing.T) *Store {
	t.Helper()
	return openStore(t, b.conn)
}

func openStore(t *testing.T, conn *natsjs.Conn) *Store {
	t.Helper()
	store, err := OpenStore(t.Context(), conn, wallclock.System{})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	return store
}

func ids(grants []credential.Grant) []credential.ID {
	listed := make([]credential.ID, 0, len(grants))
	for i := range grants {
		listed = append(listed, grants[i].ID)
	}
	return listed
}

func mustCreate(t *testing.T, conn *natsjs.Conn, replicas int) {
	t.Helper()
	if err := CreateBucket(t.Context(), conn, replicas); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
}

func TestAFreshBucketMatchesTheDesiredConfig(t *testing.T) {
	for _, nodes := range []int{singleNode, threeNodes} {
		t.Run(map[int]string{singleNode: "R1", threeNodes: "R3"}[nodes], func(t *testing.T) {
			b := startBed(t, nodes)
			mustCreate(t, b.conn, nodes)
			actual := b.config(t)
			verdict := verdictOf(&actual)
			if notes := verdict.notes(); len(notes) > 0 || actual.Replicas != nodes {
				t.Errorf("a fresh bucket differs in %v, replicas %d", notes, actual.Replicas)
			}
			if err := CreateBucket(t.Context(), b.conn, nodes); err != nil {
				t.Errorf("a second CreateBucket = %v, want nil", err)
			}
		})
	}
}

func TestTheServerReportsNoUnknownConfigField(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	reply, err := b.raw.RequestWithContext(t.Context(), natsjstest.StreamInfoAPIPrefix+StreamName, nil)
	if err != nil {
		t.Fatalf("STREAM.INFO: %v", err)
	}
	var raw struct {
		Config map[string]json.RawMessage `json:"config"`
	}
	if err := json.Unmarshal(reply.Data, &raw); err != nil {
		t.Fatalf("decode: %v", err)
	}
	known := map[string]bool{}
	for field := range reflect.TypeFor[jetstream.StreamConfig]().Fields() {
		known[strings.Split(field.Tag.Get("json"), ",")[0]] = true
	}
	var unknown []string
	for key := range raw.Config {
		if !known[key] {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		t.Errorf("the server reports config fields nats.go drops, so checkConfig cannot see them: %v", unknown)
	}
}

func TestReadStateOnASingleServerHasALeader(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	state, verdict, err := reader.readState(t.Context())
	if err != nil || state.Created.IsZero() || len(verdict.notes()) > 0 {
		t.Errorf("readState = %+v, %v, %v", state, verdict.notes(), err)
	}
}

func TestRegisterListRevokeOnTheRealBucket(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	store := b.store(t)
	first, second := testGrant(t, 1), testGrant(t, 2)
	for _, grant := range []*credential.Grant{&first, &second} {
		if err := store.Register(settleContext(t, settleTime), grant); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	if err := store.Register(settleContext(t, settleTime), &first); err != nil {
		t.Fatalf("a repeated Register of the same grant = %v, want its own record found", err)
	}
	listed, err := store.List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if diff := cmp.Diff(ids([]credential.Grant{first, second}), ids(listed.Grants)); diff != "" {
		t.Errorf("listed ids (-want +got):\n%s", diff)
	}
	var got []tokenadmin.Revocation
	for range 2 {
		revocation, err := store.Revoke(settleContext(t, settleTime), first.ID)
		if err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		got = append(got, revocation)
	}
	if diff := cmp.Diff([]tokenadmin.Revocation{tokenadmin.Revoked, tokenadmin.NothingToRevoke}, got); diff != "" {
		t.Errorf("revocations (-want +got):\n%s", diff)
	}
}

func TestARegisteredGrantReadsBackWithItsDigest(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	store := b.store(t)
	grant := testGrant(t, 3)
	if err := store.Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	listed, err := store.List(t.Context())
	if err != nil || len(listed.Grants) != 1 {
		t.Fatalf("List = %v, %v", listed, err)
	}
	if !listed.Grants[0].Digest.Equal(grant.Digest) ||
		listed.Grants[0].Tenant != grant.Tenant ||
		!listed.Grants[0].IssuedAt.Equal(grant.IssuedAt) {
		t.Errorf("listed %+v, want %+v", listed.Grants[0], grant)
	}
}

func TestLeaderGetTable(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 4)
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	nc := b.conn.Control.NATS
	entry, found, err := leaderGet(t.Context(), nc, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID))
	if err != nil || !found || entry.Sequence != 1 || entry.Header.Get(nats.MsgIdHdr) != string(grant.ID) {
		t.Errorf("present key: %+v, %v, %v", entry, found, err)
	}
	_, found, err = leaderGet(t.Context(), nc, natsjs.LocalAPIPrefix, StreamName, keyOf("aaaaaaaaaaaa"))
	if found || err != nil {
		t.Errorf("missing key: found %v, err %v", found, err)
	}
	_, _, err = leaderGet(t.Context(), nc, natsjs.LocalAPIPrefix, "KV_missing", keyOf(grant.ID))
	apiErr, isAPI := errors.AsType[*jetstream.APIError](err)
	if !isAPI || apiErr.ErrorCode != jetstream.JSErrCodeStreamNotFound {
		t.Errorf("missing stream: err = %v, want an API error 10059", err)
	}
}

func TestPurgeSubjectReportsTheCount(t *testing.T) {
	b := startBed(t, threeNodes)
	mustCreate(t, b.conn, threeNodes)
	grant := testGrant(t, 5)
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	var got []uint64
	for range 2 {
		purged, err := purge(t.Context(), b.conn.Control.NATS, StreamName, keyOf(grant.ID))
		if err != nil {
			t.Fatalf("purge: %v", err)
		}
		got = append(got, purged)
	}
	if diff := cmp.Diff([]uint64{1, 0}, got); diff != "" {
		t.Errorf("purged (-want +got):\n%s", diff)
	}
}

func TestAFullBucketRefusesIssueButAlwaysRevokes(t *testing.T) {
	b := startBed(t, threeNodes)
	mustCreate(t, b.conn, threeNodes)
	store := b.store(t)
	ctx := settleContext(t, time.Minute)
	for seed := range MaxGrants - 1 {
		if err := store.Register(ctx, new(uniqueGrant(t, seed))); err != nil {
			t.Fatalf("Register %d: %v", seed, err)
		}
	}
	last := uniqueGrant(t, MaxGrants-1)
	natsjstest.Eventually(t, "the last free place once the server has settled the write before it", func(context.Context) error {
		return store.Register(ctx, &last)
	})
	extra := uniqueGrant(t, MaxGrants)
	if err := store.Register(settleContext(t, settleTime), &extra); !errors.Is(err, tokenadmin.ErrTokenLimit) {
		t.Fatalf("Register past the limit = %v, want ErrTokenLimit", err)
	}
	revocation, err := store.Revoke(settleContext(t, settleTime), uniqueGrant(t, 0).ID)
	if err != nil || revocation != tokenadmin.Revoked {
		t.Fatalf("Revoke on a full bucket = %v, %v", revocation, err)
	}
	if err := store.Register(settleContext(t, settleTime), &extra); err != nil {
		t.Errorf("Register after a revoke on a full bucket = %v", err)
	}
	listed, err := store.List(t.Context())
	if err != nil || len(listed.Grants) != MaxGrants {
		t.Errorf("List = %d grants, %v; want %d", len(listed.Grants), err, MaxGrants)
	}
}

func uniqueGrant(t *testing.T, index int) credential.Grant {
	t.Helper()
	random := make([]byte, tokenBytes)
	for position := range credential.IDLength {
		random[position] = byte(index >> (idSymbolBits * position))
	}
	random[credential.IDLength] = byte(index)
	_, grant, err := credential.Generate(strings.NewReader(string(random)), tenanttest.Tenant, issuedAt)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return grant
}

func TestReconcileNeedsRecreateForAnIrreversibleBucket(t *testing.T) {
	for name, change := range map[string]func(c *jetstream.StreamConfig){
		"deny purge": func(c *jetstream.StreamConfig) { c.DenyPurge = true },
		"sealed":     func(c *jetstream.StreamConfig) { c.Sealed = true },
	} {
		t.Run(name, func(t *testing.T) {
			b := startBed(t, singleNode)
			mustCreate(t, b.conn, singleNode)
			config := b.config(t)
			change(&config)
			if _, err := b.js.UpdateStream(t.Context(), config); err != nil {
				t.Fatalf("UpdateStream: %v", err)
			}
			if err := reconcileBucket(t.Context(), b.conn, singleNode); !errors.Is(err, ErrNeedsRecreate) {
				t.Errorf("reconcileBucket = %v, want ErrNeedsRecreate", err)
			}
		})
	}
}

func TestReconcileFixesDriftAndReadsItBack(t *testing.T) {
	b := startBed(t, singleNode)
	b.createWith(t, singleNode, func(c *jetstream.StreamConfig) {
		c.MaxAge = natsjstest.DriftedMaxAge
		c.NoAck = true
		c.Duplicates = time.Second
	})
	if err := reconcileBucket(t.Context(), b.conn, singleNode); err != nil {
		t.Fatalf("reconcileBucket: %v", err)
	}
	if verdict := verdictOf(new(b.config(t))); verdict.drifted() {
		t.Errorf("drift left after reconcile: %v", verdict.notes())
	}
}

func TestReconcileAcceptsABucketCreatedInBetweenOnAFullVolume(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode, func(options *server.Options) {
		options.JetStreamMaxStore = MaxBucketBytes
	})
	mustCreate(t, dial(t, cluster.URLs()), singleNode)
	proxy := natsjstest.StartProxy(t, cluster.URLs()[0])
	proxy.Intercept(natsjstest.StreamMissing(StreamName, 1))

	if err := reconcileBucket(t.Context(), dial(t, []string{proxy.URL()}), singleNode); err != nil {
		t.Errorf("reconcileBucket = %v, want the bucket that is there", err)
	}
}

func TestAnInitJudgesTheBucketThatAppearedBeforeItsCreate(t *testing.T) {
	aged := func(c *jetstream.StreamConfig) {
		c.MaxAge = natsjstest.DriftedMaxAge
	}
	neverPurged := func(c *jetstream.StreamConfig) {
		c.DenyPurge = true
	}
	noRoom := func() natsjstest.Verdict {
		return natsjstest.Answer([]byte(natsjstest.NoRoomAnswer))
	}
	tests := []struct {
		name    string
		args    func(c *jetstream.StreamConfig)
		create  func() natsjstest.Verdict
		wantErr error
	}{
		{
			name:   "the name is taken and the drift is repaired",
			args:   aged,
			create: natsjstest.Forward,
		},
		{
			name:   "there is no room and the drift is repaired",
			args:   aged,
			create: noRoom,
		},
		{
			name:   "the answer is lost and the drift is repaired",
			args:   aged,
			create: natsjstest.LoseReply,
		},
		{
			name:    "the name is taken and the drift cannot be repaired",
			args:    neverPurged,
			create:  natsjstest.Forward,
			wantErr: ErrNeedsRecreate,
		},
		{
			name:    "there is no room and the drift cannot be repaired",
			args:    neverPurged,
			create:  noRoom,
			wantErr: ErrNeedsRecreate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := startBed(t, singleNode)
			b.createWith(t, singleNode, tt.args)
			proxy := natsjstest.StartProxy(t, b.cluster.URLs()[0])
			unseen := natsjstest.StreamMissing(StreamName, 1)
			answered := natsjstest.OnceOn(natsjstest.StreamCreateAPIPrefix+StreamName, tt.create)
			proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
				if f.Subject == natsjstest.StreamCreateAPIPrefix+StreamName {
					return answered(f)
				}
				return unseen(f)
			})

			err := reconcileBucket(t.Context(), dial(t, []string{proxy.URL()}), singleNode)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("reconcileBucket = %v, want %v", err, tt.wantErr)
			}
			left := verdictOf(new(b.config(t)))
			difftest.Assert(t, "drift left only where it was refused", tt.wantErr != nil, left.drifted() || left.irreversible())
		})
	}
}

func TestReconcileThatCannotReadTheBucketCreatesNothing(t *testing.T) {
	b := startBed(t, singleNode)
	proxy := natsjstest.StartProxy(t, b.cluster.URLs()[0])
	proxy.Intercept(natsjstest.StreamUnreadable(StreamName))

	err := reconcileBucket(t.Context(), dial(t, []string{proxy.URL()}), singleNode)

	if _, created := natsjstest.StreamInfo(t, b.cluster.URLs()[0], StreamName); created ||
		!natsjs.HasCode(err, natsjstest.CodeStreamUnreadable) {
		t.Errorf("reconcileBucket = %v, bucket created %t, want the failed read and no bucket", err, created)
	}
}

func TestABucketNATSRefusesToCreateIsNotASuccess(t *testing.T) {
	for name, prepare := range map[string]func(context.Context, *natsjs.Conn, int) error{
		"init":  reconcileBucket,
		"issue": CreateBucket,
	} {
		t.Run(name, func(t *testing.T) {
			b := startBed(t, singleNode)

			err := prepare(t.Context(), b.conn, threeNodes)

			if _, created := natsjstest.StreamInfo(t, b.cluster.URLs()[0], StreamName); created ||
				!natsjs.HasCode(err, codeReplicasNeedACluster) {
				t.Errorf("prepare = %v, bucket created %t, want the refusal and no bucket", err, created)
			}
		})
	}
}

func TestABucketJustCreatedIsNotReadAgain(t *testing.T) {
	tests := []struct {
		name string
		args func(context.Context, *natsjs.Conn, int) error
		want int64
	}{
		{
			name: "an init reads it once before the create",
			args: reconcileBucket,
			want: 1,
		},
		{
			name: "an issue never reads it",
			args: CreateBucket,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := startBed(t, singleNode)
			proxy := natsjstest.StartProxy(t, b.cluster.URLs()[0])
			reads := proxy.CountReads(StreamName)

			if err := tt.args(t.Context(), dial(t, []string{proxy.URL()}), singleNode); err != nil {
				t.Fatalf("prepare the bucket: %v", err)
			}

			difftest.Assert(t, "reads of the bucket", tt.want, reads.Load())
		})
	}
}

func TestReconcileCreatesAMissingBucket(t *testing.T) {
	b := startBed(t, singleNode)
	if err := reconcileBucket(t.Context(), b.conn, singleNode); err != nil {
		t.Fatalf("reconcileBucket: %v", err)
	}
	if actual := b.config(t); actual.Name != StreamName {
		t.Errorf("stream %q", actual.Name)
	}
}

func TestIssueNeverChangesAnExistingBucket(t *testing.T) {
	b := startBed(t, singleNode)
	b.createWith(t, singleNode, func(c *jetstream.StreamConfig) {
		c.MaxAge = natsjstest.DriftedMaxAge
	})
	before := b.config(t)
	if err := CreateBucket(t.Context(), b.conn, singleNode); err != nil {
		t.Fatalf("CreateBucket on a drifted bucket = %v", err)
	}
	if after := b.config(t); after.MaxAge != before.MaxAge {
		t.Errorf("CreateBucket changed MaxAge %s → %s", before.MaxAge, after.MaxAge)
	}
}

func TestInitNeverLowersReplicasOrDropsPlacement(t *testing.T) {
	b := startBed(t, threeNodes)
	placement := &jetstream.Placement{
		Cluster: natsjstest.ClusterName,
	}
	b.createWith(t, threeNodes, func(c *jetstream.StreamConfig) {
		c.Placement = placement
		c.NoAck = true
	})
	if err := reconcileBucket(t.Context(), b.conn, singleNode); err != nil {
		t.Fatalf("reconcileBucket: %v", err)
	}
	actual := b.config(t)
	placed := actual.Placement != nil && actual.Placement.Cluster == natsjstest.ClusterName
	if actual.Replicas != threeNodes || !placed || actual.NoAck {
		t.Errorf("replicas %d, placement %+v, no ack %v", actual.Replicas, actual.Placement, actual.NoAck)
	}
}

func TestInitRaisesReplicas(t *testing.T) {
	b := startBed(t, threeNodes)
	mustCreate(t, b.conn, singleNode)
	if err := reconcileBucket(t.Context(), b.conn, threeNodes); err != nil {
		t.Fatalf("reconcileBucket: %v", err)
	}
	if actual := b.config(t); actual.Replicas != threeNodes {
		t.Errorf("replicas %d, want %d", actual.Replicas, threeNodes)
	}
}

func TestAnIrreversibleBucketRefusesWritesButLists(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 6)
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	config := b.config(t)
	config.DenyPurge = true
	if _, err := b.js.UpdateStream(t.Context(), config); err != nil {
		t.Fatalf("UpdateStream: %v", err)
	}
	store := b.store(t)
	err := store.Register(settleContext(t, settleTime), new(testGrant(t, 7)))
	if !errors.Is(err, tokenadmin.ErrStoreUnavailable) || !errors.Is(err, ErrIrreversible) {
		t.Errorf("Register = %v, want ErrStoreUnavailable and ErrIrreversible", err)
	}
	if _, err := store.Revoke(settleContext(t, settleTime), grant.ID); !errors.Is(err, tokenadmin.ErrRevokeBlocked) ||
		!errors.Is(err, ErrIrreversible) {
		t.Errorf("Revoke = %v, want ErrRevokeBlocked from the bucket check, before any purge", err)
	}
	if listed, err := store.List(t.Context()); err != nil || len(listed.Grants) != 1 {
		t.Errorf("List = %v, %v", listed, err)
	}
	directory, err := OpenDirectory(t.Context(), b.conn, testOptions())
	if err != nil || !directory.Stats().RevokeBlocked || directory.Stats().Tokens != 1 {
		t.Errorf("OpenDirectory = %v; stats %+v", err, directory.Stats())
	}
}

func TestADriftedBucketStillRevokesAndLists(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 8)
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	config := b.config(t)
	config.MaxAge = natsjstest.DriftedMaxAge
	config.NoAck = true
	if _, err := b.js.UpdateStream(t.Context(), config); err != nil {
		t.Fatalf("UpdateStream: %v", err)
	}
	store := b.store(t)
	if diff := cmp.Diff([]string{"MaxAge", "NoAck"}, store.ConfigNotes()); diff != "" {
		t.Errorf("notes (-want +got):\n%s", diff)
	}
	if err := store.Register(settleContext(t, settleTime), new(testGrant(t, 9))); !errors.Is(err, ErrBucketDrift) {
		t.Errorf("Register = %v, want ErrBucketDrift", err)
	}
	if listed, err := store.List(t.Context()); err != nil || len(listed.Grants) != 1 {
		t.Errorf("List = %v, %v", listed, err)
	}
	revocation, err := store.Revoke(settleContext(t, settleTime), grant.ID)
	if err != nil || revocation != tokenadmin.Revoked {
		t.Errorf("Revoke = %v, %v; a drift must never block a revocation", revocation, err)
	}
	if _, err := OpenDirectory(t.Context(), b.conn, testOptions()); !errors.Is(err, ErrBucketDrift) || WaitsFor(err) {
		t.Errorf("OpenDirectory = %v, want ErrBucketDrift that does not wait", err)
	}
}

func TestOpenOnAMissingBucketWaits(t *testing.T) {
	b := startBed(t, singleNode)
	_, storeErr := OpenStore(t.Context(), b.conn, wallclock.System{})
	_, directoryErr := OpenDirectory(t.Context(), b.conn, testOptions())
	for _, err := range []error{storeErr, directoryErr} {
		if !errors.Is(err, ErrBucketMissing) || !WaitsFor(err) {
			t.Errorf("err = %v, want ErrBucketMissing that waits", err)
		}
	}
}

func TestAnInvalidEntryDisablesOnlyItsToken(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	good := testGrant(t, 10)
	if err := b.store(t).Register(settleContext(t, settleTime), &good); err != nil {
		t.Fatalf("Register: %v", err)
	}
	for _, value := range []string{`{"v":2}`, strings.Repeat("x", MaxValueBytes+1)} {
		bad := uniqueGrant(t, len(value))
		if _, err := b.js.Publish(t.Context(), keyOf(bad.ID), []byte(value)); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	directory, err := OpenDirectory(t.Context(), b.conn, testOptions())
	if err != nil {
		t.Fatalf("OpenDirectory: %v", err)
	}
	stats := directory.Stats()
	_, found := directory.Snapshot(t.Context()).Grants[good.ID]
	if !found || stats.Tokens != 1 || stats.InvalidEntries != 2 {
		t.Errorf("stats %+v, good grant found %v", stats, found)
	}
}

func TestMoreKeysThanTheLimitAreRefused(t *testing.T) {
	b := startBed(t, singleNode)
	b.createWith(t, singleNode, func(c *jetstream.StreamConfig) { c.MaxMsgs = -1; c.MaxBytes = -1 })
	for index := range MaxGrants + 1 {
		if _, err := b.js.Publish(t.Context(), keyOf(uniqueGrant(t, index).ID), []byte(`{}`)); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	_, verdict, err := reader.readEntries(t.Context())
	if !errors.Is(err, ErrTooManyKeys) {
		t.Fatalf("readEntries = %v, want ErrTooManyKeys", err)
	}
	difftest.Assert(t, "drifted fields", []string{"MaxMsgs", "MaxBytes"}, verdict.notes())
}

func TestAnUnknownTopLevelSubjectIsNotAGrant(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	if _, err := b.js.Publish(t.Context(), subjectPrefix+"NOT-AN-ID", []byte(`{}`)); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	directory, err := OpenDirectory(t.Context(), b.conn, testOptions())
	if err != nil || directory.Stats().Tokens != 0 || directory.Stats().InvalidEntries != 1 {
		t.Errorf("OpenDirectory = %v, stats %+v", err, directory.Stats())
	}
}

type lossyBed struct {
	*bed
	proxy *natsjstest.Proxy
	conn  *natsjs.Conn
}

func startLossy(t *testing.T) *lossyBed {
	t.Helper()
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	proxy := natsjstest.StartProxy(t, b.cluster.URLs()[0])
	return &lossyBed{
		bed:   b,
		proxy: proxy,
		conn:  dial(t, []string{proxy.URL()}),
	}
}

func once(prefix string, verdict func() natsjstest.Verdict) func(f *natsjstest.Frame) natsjstest.Verdict {
	spent := false
	return func(f *natsjstest.Frame) natsjstest.Verdict {
		if !strings.HasPrefix(f.Subject, prefix) || spent {
			return natsjstest.Forward()
		}
		spent = true
		return verdict()
	}
}

func TestRegisterSettlesALostReply(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	l.proxy.Intercept(once(subjectPrefix, natsjstest.LoseReply))
	if err := store.Register(settleContext(t, settleTime), new(testGrant(t, 11))); err != nil {
		t.Fatalf("Register after a lost reply = %v, want the settle to find its own record", err)
	}
	if l.proxy.AnswersAltered() != 1 {
		t.Errorf("replies lost %d, want 1", l.proxy.AnswersAltered())
	}
}

func TestRegisterSettlesAnInProcessReply(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	inProcess := []byte(`{"error":{"code":503,"err_code":10158,"description":"duplicate message id is in process"}}`)
	l.proxy.Intercept(once(subjectPrefix, func() natsjstest.Verdict { return natsjstest.Answer(inProcess) }))
	if err := store.Register(settleContext(t, settleTime), new(testGrant(t, 12))); err != nil {
		t.Fatalf("Register after a 10158 = %v", err)
	}
}

func TestADuplicateWithoutTheKeyIsUnknown(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	duplicate := []byte(`{"stream":"` + StreamName + `","seq":1,"duplicate":true}`)
	noMessage := []byte(`{"error":{"code":404,"err_code":10037,"description":"no message found"}}`)
	var published atomic.Int32
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		switch {
		case strings.HasPrefix(f.Subject, subjectPrefix):
			published.Add(1)
			return natsjstest.Answer(duplicate)
		case strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix):
			return natsjstest.Answer(noMessage)
		default:
			return natsjstest.Forward()
		}
	})
	err := store.Register(settleContext(t, settleTime), new(testGrant(t, 13)))
	if sent := published.Load(); !errors.Is(err, tokenadmin.ErrOutcomeUnknown) || sent != 1 {
		t.Errorf("Register = %v after %d publishes; want unknown without retrying a duplicate", err, sent)
	}
}

func TestRegisterWithLostRepliesEndsUnknownWithinTheBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := natsjstest.ConnectSilent(t).NATS
		store := storeOn(t, client)
		started := time.Now()

		err := store.Register(settleContext(t, lostBudget), new(testGrant(t, 14)))

		took := time.Since(started)
		if !errors.Is(err, tokenadmin.ErrOutcomeUnknown) {
			t.Errorf("Register = %v, want ErrOutcomeUnknown", err)
		}
		difftest.Assert(t, "time for one publish and one read without an answer", 3*time.Second, took)
		difftest.Assert(t, "messages sent: one publish and one read", uint64(2), client.Stats().OutMsgs)
	})
}

func TestTheCompensationBudgetFitsTwoAttempts(t *testing.T) {
	tests := []struct {
		name string
		args time.Duration
		want int
	}{
		{
			name: "the budget of the program",
			args: adminBudget().Compensation,
			want: 2,
		},
		{
			name: "the budget of the program after 50 ms of delay",
			args: adminBudget().Compensation - 50*time.Millisecond,
			want: 2,
		},
		{
			name: "five seconds",
			args: 5 * time.Second,
			want: 1,
		},
		{
			name: "one attempt",
			args: 2 * time.Second,
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silent := natsjstest.ConnectSilent(t)

				_, err := storeOn(t, silent.NATS).Revoke(settleContext(t, tt.args), testGrant(t, 19).ID)

				if !errors.Is(err, tokenadmin.ErrOutcomeUnknown) {
					t.Errorf("Revoke = %v, want ErrOutcomeUnknown", err)
				}
				synctest.Wait()
				difftest.Assert(t, "attempts to revoke", tt.want, silent.Requests(natsjstest.StreamPurgeAPIPrefix))
			})
		})
	}
}

func storeOn(t *testing.T, client *nats.Conn) *Store {
	t.Helper()
	conn := &natsjs.Conn{
		Control: &natsjs.Link{
			NATS: client,
		},
	}
	js, err := conn.ControlJetStream()
	if err != nil {
		t.Fatalf("ControlJetStream: %v", err)
	}
	return newStore(client, js, wallclock.System{})
}

func TestRevokeSettlesALostReply(t *testing.T) {
	l := startLossy(t)
	grant := testGrant(t, 15)
	if err := l.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	store := openStore(t, l.conn)
	l.proxy.Intercept(once(natsjstest.StreamPurgeAPIPrefix, natsjstest.LoseReply))
	revocation, err := store.Revoke(settleContext(t, settleTime), grant.ID)
	if err != nil || revocation != tokenadmin.Absent {
		t.Errorf("Revoke after a lost reply = %v, %v; want Absent", revocation, err)
	}
	if _, found, err := leaderGet(t.Context(), l.raw, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID)); found || err != nil {
		t.Errorf("the key survived the revoke: found %v, err %v", found, err)
	}
}

func TestLostKVQuorumMakesReadsFail(t *testing.T) {
	b := startBed(t, threeNodes)
	mustCreate(t, b.conn, threeNodes)
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	if _, _, err := reader.readState(t.Context()); err != nil {
		t.Fatalf("readState with a quorum: %v", err)
	}
	b.cluster.Stop(1)
	b.cluster.Stop(2)
	var lost error
	waittest.EventuallyEvery(t, "a failed read after two of three nodes stopped", quorumWithin, pollEvery, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), checkTime)
		defer cancel()
		_, _, lost = reader.readState(ctx)
		return lost != nil
	})
	if !WaitsFor(lost) {
		t.Errorf("a lost quorum gives %v, which does not wait", lost)
	}
}

func TestWritesDuringAReconnectEndUnavailable(t *testing.T) {
	grant := testGrant(t, 16)
	tests := []struct {
		name string
		args func(ctx context.Context, store *Store) error
	}{
		{
			name: "register",
			args: func(ctx context.Context, store *Store) error {
				return store.Register(ctx, &grant)
			},
		},
		{
			name: "revoke",
			args: func(ctx context.Context, store *Store) error {
				_, err := store.Revoke(ctx, grant.ID)
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silent := natsjstest.ConnectSilent(t)
				store := storeOn(t, silent.NATS)
				silent.Leave(t)
				synctest.Wait()
				if !silent.NATS.IsReconnecting() {
					t.Fatalf("the client is %s after its server left, want it reconnecting", silent.NATS.Status())
				}
				started := time.Now()

				err := tt.args(settleContext(t, lostBudget), store)

				took := time.Since(started)
				if !errors.Is(err, tokenadmin.ErrStoreUnavailable) || errors.Is(err, tokenadmin.ErrOutcomeUnknown) {
					t.Errorf("err = %v; nothing was sent, so the store is unavailable, not unknown", err)
				}
				difftest.Assert(t, "retries until no room for a write is left", 2*time.Second, took)
			})
		})
	}
}

func TestAFailedKeyReadStillReturnsTheDriftOfTheBucket(t *testing.T) {
	l := startLossy(t)
	if err := l.store(t).Register(settleContext(t, settleTime), new(testGrant(t, 18))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	drifted := l.config(t)
	drifted.MaxMsgs = -1
	if _, err := l.js.UpdateStream(t.Context(), drifted); err != nil {
		t.Fatalf("UpdateStream: %v", err)
	}
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix) {
			return natsjstest.Answer([]byte(`{}`))
		}
		return natsjstest.Forward()
	})
	reader := bucketReader{
		nc:     l.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}

	_, verdict, err := reader.readEntries(t.Context())

	if !errors.Is(err, errMalformedAnswer) || WaitsFor(err) {
		t.Fatalf("readEntries = %v, want %v that ends the start", err, errMalformedAnswer)
	}
	difftest.Assert(t, "drifted fields", []string{"MaxMsgs"}, verdict.notes())
}

func TestAFailedKeyReadFailsTheRereadInsteadOfDroppingTheGrant(t *testing.T) {
	l := startLossy(t)
	if err := l.store(t).Register(settleContext(t, settleTime), new(testGrant(t, 17))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix) {
			return natsjstest.Answer([]byte(natsjstest.UnavailableAnswer))
		}
		return natsjstest.Forward()
	})
	reader := bucketReader{
		nc:     l.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	entries, _, err := reader.readEntries(t.Context())
	if err == nil || errors.Is(err, errInvalidEntry) {
		t.Errorf("readEntries = %+v, %v; a failed key read must fail the whole reread", entries, err)
	}
}

func TestAKeyPurgedDuringARereadIsAbsent(t *testing.T) {
	l := startLossy(t)
	kept, purged := testGrant(t, 18), testGrant(t, 19)
	for _, grant := range []*credential.Grant{&kept, &purged} {
		if err := l.store(t).Register(settleContext(t, settleTime), grant); err != nil {
			t.Fatalf("Register: %v", err)
		}
	}
	raw := l.raw
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		reread := strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix)
		if reread && strings.Contains(string(f.Payload), string(purged.ID)) {
			if _, err := purge(t.Context(), raw, StreamName, keyOf(purged.ID)); err != nil {
				t.Errorf("purge during the reread: %v", err)
			}
		}
		return natsjstest.Forward()
	})
	reader := bucketReader{
		nc:     l.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	entries, _, err := reader.readEntries(t.Context())
	if err != nil {
		t.Fatalf("readEntries: %v", err)
	}
	_, keptFound := entries.Grants[kept.ID]
	_, purgedFound := entries.Grants[purged.ID]
	if !keptFound || purgedFound || len(entries.Invalid) != 0 {
		t.Errorf("entries %+v; want the purged key absent and nothing invalid", entries)
	}
}

func TestAnIDHeldByAnotherTenantIsTaken(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 20)
	other := grant
	other.Tenant = "bank"
	if err := b.store(t).Register(settleContext(t, settleTime), &other); err != nil {
		t.Fatalf("Register of the other tenant: %v", err)
	}
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); !errors.Is(err, tokenadmin.ErrIDTaken) {
		t.Errorf("Register = %v, want ErrIDTaken for a grant of another tenant", err)
	}
	if listed, err := b.store(t).List(t.Context()); err != nil || len(listed.Grants) != 1 || listed.Grants[0].Tenant != "bank" {
		t.Errorf("List = %v, %v; the other tenant's grant must stay", listed, err)
	}
}

func TestAnInvalidRecordAtTheIDIsWithdrawn(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 24)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	if _, err := b.js.Publish(t.Context(), keyOf(grant.ID), value); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	err = b.store(t).Register(settleContext(t, settleTime), &grant)
	if !errors.Is(err, ErrUnacceptedGrant) || !errors.Is(err, tokenadmin.ErrStoreUnavailable) {
		t.Errorf("Register = %v; a record the directory refuses is not a taken id", err)
	}
	if _, found, err := leaderGet(t.Context(), b.raw, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID)); found || err != nil {
		t.Errorf("the refused record stayed: found %v, err %v", found, err)
	}
}

func TestAReadFailureAfterAFreshPublishIsASuccess(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	l.proxy.Intercept(once(natsjstest.StreamMsgGetAPIPrefix, natsjstest.LoseReply))
	if err := store.Register(settleContext(t, settleTime), new(testGrant(t, 25))); err != nil {
		t.Errorf("Register = %v; an acknowledged publish stays a success when the read-back is lost", err)
	}
}

func TestAKVDeleteMarkerIsNeitherAGrantNorInvalid(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	deleted := testGrant(t, 22)
	if err := b.store(t).Register(settleContext(t, settleTime), new(testGrant(t, 21))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	marker := &nats.Msg{Subject: keyOf(deleted.ID), Header: nats.Header{operationHeader: []string{operationDelete}}}
	if _, err := b.js.PublishMsg(t.Context(), marker); err != nil {
		t.Fatalf("PublishMsg: %v", err)
	}
	directory, err := OpenDirectory(t.Context(), b.conn, testOptions())
	if err != nil {
		t.Fatalf("OpenDirectory: %v", err)
	}
	if stats := directory.Stats(); stats.Tokens != 1 || stats.InvalidEntries != 0 {
		t.Errorf("stats %+v; a delete marker hides its key and is not invalid", stats)
	}
}

func TestAFullBucketAfterALostPublishIsUnknown(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	filler := l.store(t)
	ctx := settleContext(t, time.Minute)
	for index := range MaxGrants {
		if err := filler.Register(ctx, new(uniqueGrant(t, index))); err != nil {
			t.Fatalf("Register %d: %v", index, err)
		}
	}
	l.proxy.Intercept(once(subjectPrefix, natsjstest.Drop))
	err := store.Register(settleContext(t, settleTime), new(uniqueGrant(t, MaxGrants)))
	if !errors.Is(err, tokenadmin.ErrOutcomeUnknown) || errors.Is(err, tokenadmin.ErrTokenLimit) {
		t.Errorf("Register = %v; a full bucket after a publish that may have landed proves nothing", err)
	}
}

func TestAClosedConnectionIsUnavailable(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	conn := dial(t, b.cluster.URLs())
	store := openStore(t, conn)
	conn.Control.NATS.Close()
	grant := testGrant(t, 23)
	registerErr := store.Register(settleContext(t, settleTime), &grant)
	_, revokeErr := store.Revoke(settleContext(t, settleTime), grant.ID)
	for _, err := range []error{registerErr, revokeErr} {
		if !errors.Is(err, tokenadmin.ErrStoreUnavailable) || errors.Is(err, tokenadmin.ErrOutcomeUnknown) {
			t.Errorf("err = %v; a closed connection sends nothing", err)
		}
	}
}

func TestListWithoutACallerDeadlineEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storeOn(t, natsjstest.ConnectSilent(t).NATS)
		started := time.Now()

		_, err := store.List(t.Context())

		took := time.Since(started)
		if !errors.Is(err, tokenadmin.ErrStoreUnavailable) {
			t.Errorf("List = %v, want ErrStoreUnavailable", err)
		}
		difftest.Assert(t, "time spent on a silent server", 7*time.Second, took)
	})
}

func TestOnlyABucketPublishIsAGrant(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	legit := testGrant(t, 30)
	if err := b.store(t).Register(settleContext(t, settleTime), &legit); err != nil {
		t.Fatalf("Register: %v", err)
	}
	expected := func(id credential.ID) nats.Header {
		return nats.Header{
			jetstream.MsgIDHeader:               []string{string(id)},
			jetstream.ExpectedStreamHeader:      []string{StreamName},
			jetstream.ExpectedLastSubjSeqHeader: []string{"0"},
		}
	}
	forged := map[string]func(id credential.ID) nats.Header{
		"no headers": func(credential.ID) nats.Header { return nil },
		"an empty Nats-Stream before the real ones": func(id credential.ID) nats.Header {
			header := expected(id)
			header["Nats-Stream"] = []string{""}
			return header
		},
		"another message id": func(id credential.ID) nats.Header {
			header := expected(id)
			header[jetstream.MsgIDHeader] = []string{"other"}
			return header
		},
		"a doubled expected stream": func(id credential.ID) nats.Header {
			header := expected(id)
			header[jetstream.ExpectedStreamHeader] = []string{StreamName, StreamName}
			return header
		},
		"a lower case key": func(id credential.ID) nats.Header {
			header := expected(id)
			delete(header, jetstream.MsgIDHeader)
			header["nats-msg-id"] = []string{string(id)}
			return header
		},
	}
	index := 0
	for name, header := range forged {
		grant := uniqueGrant(t, 900+index)
		index++
		value, err := encodeEntry(&grant)
		if err != nil {
			t.Fatalf("encodeEntry: %v", err)
		}
		msg := &nats.Msg{Subject: keyOf(grant.ID), Data: value, Header: header(grant.ID)}
		if _, err := b.raw.RequestMsgWithContext(t.Context(), msg); err != nil {
			t.Fatalf("%s: publish: %v", name, err)
		}
	}
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	entries, _, err := reader.readEntries(t.Context())
	if err != nil {
		t.Fatalf("readEntries: %v", err)
	}
	_, found := entries.Grants[legit.ID]
	if !found || len(entries.Grants) != 1 || len(entries.Invalid) != len(forged) {
		t.Errorf("grants %d, invalid %d; want only the registered grant and %d invalid",
			len(entries.Grants), len(entries.Invalid), len(forged))
	}
}

func TestARegisterWritesExactlyItsThreeHeaders(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 31)
	if err := b.store(t).Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	entry, found, err := leaderGet(t.Context(), b.raw, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID))
	if err != nil || !found {
		t.Fatalf("leaderGet = %v, %v", found, err)
	}
	if !published(entry, grant.ID) {
		t.Errorf("a registered entry carries %v; the reader admits only the three publish headers", entry.Header)
	}
}

func TestARepublishIntoTheBucketIsNoGrant(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	grant := testGrant(t, 32)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	_, err = b.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:      "EVIL",
		Subjects:  []string{"evil.x"},
		Storage:   jetstream.MemoryStorage,
		RePublish: &jetstream.RePublish{Source: "evil.x", Destination: keyOf(grant.ID)},
	})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	msg := &nats.Msg{Subject: "evil.x", Data: value, Header: nats.Header{
		jetstream.MsgIDHeader:               []string{string(grant.ID)},
		jetstream.ExpectedLastSubjSeqHeader: []string{"0"},
	}}
	if _, err := b.js.PublishMsg(t.Context(), msg); err != nil {
		t.Fatalf("PublishMsg: %v", err)
	}
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	entries := awaitInvalidEntries(t, reader, 1)
	if len(entries.Grants) != 0 {
		t.Errorf("a republished value became a grant")
	}
}

func awaitInvalidEntries(t *testing.T, reader bucketReader, invalid int) bucketEntries {
	t.Helper()
	var entries bucketEntries
	waittest.EventuallyEvery(t, "the invalid values in the bucket", quorumWithin, pollEvery, func() bool {
		read, _, err := reader.readEntries(t.Context())
		if err != nil {
			t.Fatalf("readEntries: %v", err)
		}
		entries = read
		return len(read.Invalid) == invalid
	})
	return entries
}

func rawPublish(t *testing.T, url, subject, header, payload string) {
	t.Helper()
	conn, err := new(net.Dialer).DialContext(t.Context(), "tcp", strings.TrimPrefix(url, "nats://"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Logf("close the raw connection: %v", err)
		}
	})
	reader := bufio.NewReader(conn)
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatalf("INFO: %v", err)
	}
	const connect = "CONNECT {\"headers\":true,\"verbose\":false,\"protocol\":1}\r\n"
	frame := fmt.Sprintf("%sSUB %s 1\r\nHPUB %s %s %d %d\r\n%s%s\r\n",
		connect, rawAckSubject, subject, rawAckSubject, len(header), len(header)+len(payload), header, payload)
	if _, err := conn.Write([]byte(frame)); err != nil {
		t.Fatalf("write: %v", err)
	}
	awaitStreamReply(t, reader)
}

const rawAckSubject = "raw.ack"

func awaitStreamReply(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("await the stream reply: %v", err)
		}
		if strings.HasPrefix(line, "MSG "+rawAckSubject+" ") {
			return
		}
		if strings.HasPrefix(line, "-ERR") {
			t.Fatalf("server answered %q", line)
		}
	}
}

func TestAnUndecodableHeaderDisablesOnlyItsKey(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	if err := b.store(t).Register(settleContext(t, settleTime), new(testGrant(t, 33))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	rawPublish(t, b.cluster.URLs()[0], keyOf(uniqueGrant(t, 950).ID), "NATS/1.0\r\nbogus line without a colon\r\n\r\n", "x")
	directory, err := OpenDirectory(t.Context(), b.conn, testOptions())
	if err != nil {
		t.Fatalf("OpenDirectory: %v", err)
	}
	if stats := directory.Stats(); stats.Tokens != 1 || stats.InvalidEntries != 1 {
		t.Errorf("stats %+v; a broken header must disable only its own key", stats)
	}
}

func lineFeedHeader(id credential.ID, tail string) string {
	return "NATS/1.0\r\nNats-Msg-Id: " + string(id) +
		"\nNats-Expected-Stream: " + StreamName +
		"\nNats-Expected-Last-Subject-Sequence: 0" + tail
}

func TestHeadersSplitByABareLineFeedAreNoGrant(t *testing.T) {
	b := startBed(t, singleNode)
	mustCreate(t, b.conn, singleNode)
	direct, republished := uniqueGrant(t, 960), uniqueGrant(t, 961)
	_, err := b.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:      "EVILRP",
		Subjects:  []string{"evil.rp"},
		Storage:   jetstream.MemoryStorage,
		RePublish: &jetstream.RePublish{Source: "evil.rp", Destination: keyOf(republished.ID)},
	})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	for _, forged := range []struct {
		subject string
		grant   credential.Grant
		tail    string
	}{
		{subject: keyOf(direct.ID), grant: direct, tail: "\r\n\r\n"},
		{subject: "evil.rp", grant: republished, tail: "\n\nPad: x\r\n\r\n"},
	} {
		value, err := encodeEntry(&forged.grant)
		if err != nil {
			t.Fatalf("encodeEntry: %v", err)
		}
		rawPublish(t, b.cluster.URLs()[0], forged.subject, lineFeedHeader(forged.grant.ID, forged.tail), string(value))
	}
	reader := bucketReader{
		nc:     b.conn.Control.NATS,
		api:    natsjs.LocalAPIPrefix,
		stream: StreamName,
	}
	entries := awaitInvalidEntries(t, reader, 2)
	if len(entries.Grants) != 0 {
		t.Errorf("headers the server never parsed became a grant")
	}
}

func TestARevokeAnsweredByANonLeaderIsUnknownNotUnavailable(t *testing.T) {
	const (
		aliveAtTheLastStop              = keptReplicas + 1
		nodesWithoutQuorumAtTheLastStop = 2 * aliveAtTheLastStop
	)
	cluster := natsjstest.Start(t, nodesWithoutQuorumAtTheLastStop)
	conn := dial(t, cluster.URLs())
	mustCreate(t, conn, threeNodes)
	store := openStore(t, conn)
	grant := testGrant(t, 34)
	if err := store.Register(settleContext(t, settleTime), &grant); err != nil {
		t.Fatalf("Register: %v", err)
	}
	time.Sleep(metaSettles)
	kept := stopAllButTwoReplicas(t, cluster)
	bucketLeader := awaitLeader(t, "a bucket leader among the kept replicas", kept, leadsBucket)
	follower := kept[(bucketLeader+1)%len(kept)]
	js := natsjstest.JetStream(t, follower.ClientURL())
	awaitMetaLeaderless(t, js.Conn(), kept)
	revokeErr := awaitRevokeError(t, storeOn(t, js.Conn()), grant.ID)
	if !errors.Is(revokeErr, tokenadmin.ErrOutcomeUnknown) {
		t.Errorf("Revoke = %v; a non-leader answer may follow an applied purge, so it is unknown, never unavailable", revokeErr)
	}
}

func stopAllButTwoReplicas(t *testing.T, cluster *natsjstest.Cluster) []*server.Server {
	t.Helper()
	metaLeader := awaitLeader(t, "a metadata leader to stop last", cluster.Servers, (*server.Server).JetStreamIsLeader)
	var kept []*server.Server
	for node, running := range cluster.Servers {
		if node == metaLeader {
			continue
		}
		if len(kept) < keptReplicas && holdsBucket(running) {
			kept = append(kept, running)
			continue
		}
		cluster.Stop(node)
	}
	cluster.Stop(metaLeader)
	if len(kept) != keptReplicas {
		t.Fatalf("kept %d replicas of the bucket, want %d", len(kept), keptReplicas)
	}
	return kept
}

func awaitLeader(t *testing.T, what string, running []*server.Server, leads func(*server.Server) bool) int {
	t.Helper()
	leader := -1
	waittest.EventuallyWithin(t, what, quorumWithin, func() bool {
		leader = slices.IndexFunc(running, leads)
		return leader >= 0
	})
	return leader
}

func holdsBucket(running *server.Server) bool {
	return running.JetStreamIsStreamAssigned(server.DEFAULT_GLOBAL_ACCOUNT, StreamName)
}

func leadsBucket(running *server.Server) bool {
	return running.JetStreamIsStreamLeader(server.DEFAULT_GLOBAL_ACCOUNT, StreamName)
}

func awaitMetaLeaderless(t *testing.T, client *nats.Conn, kept []*server.Server) {
	t.Helper()
	waittest.SettleEvery(t, "a leaderless meta group", metaLeaderless, pollEvery, func() error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := purge(ctx, client, StreamName, keyOf("aaaaaaaaaaaa"))
		if natsjs.HasCode(err, codeClusterUnavailable) {
			return nil
		}
		if err == nil {
			err = errPurgeSucceeded
		}
		return fmt.Errorf("metadata leader by kept server %q, last purge: %w", metaLeadersKnownTo(t, kept), err)
	})
}

func metaLeadersKnownTo(t *testing.T, kept []*server.Server) map[string]string {
	t.Helper()
	leaders := make(map[string]string, len(kept))
	for _, running := range kept {
		info, err := running.Jsz(nil)
		if err != nil {
			t.Fatalf("Jsz of %s: %v", running.Name(), err)
		}
		leaders[running.Name()] = info.Meta.Leader
	}
	return leaders
}

func awaitRevokeError(t *testing.T, store *Store, id credential.ID) error {
	t.Helper()
	answers := map[tokenadmin.Revocation]string{
		tokenadmin.Revoked:         "revoked",
		tokenadmin.Absent:          "absent",
		tokenadmin.NothingToRevoke: "nothing to revoke",
	}
	var revokeErr error
	waittest.SettleEvery(t, "a revoke that ends in an error", quorumWithin, pollEvery, func() error {
		var revocation tokenadmin.Revocation
		revocation, revokeErr = store.Revoke(settleContext(t, settleTime), id)
		if revokeErr == nil {
			return fmt.Errorf("last answer %q: %w", answers[revocation], errRevokeSucceeded)
		}
		return nil
	})
	return revokeErr
}

func TestARegisterTheDirectoryWouldRefuseIsAnError(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	grant := testGrant(t, 35)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	stripped := fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"hdrs":%q,"data":%q,"time":"2026-11-22T00:00:00Z"}}`,
		keyOf(grant.ID),
		base64.StdEncoding.EncodeToString([]byte("NATS/1.0\r\nNats-Msg-Id: "+string(grant.ID)+"\r\n\r\n")),
		base64.StdEncoding.EncodeToString(value),
	)
	l.proxy.Intercept(once(natsjstest.StreamMsgGetAPIPrefix, func() natsjstest.Verdict {
		return natsjstest.Answer([]byte(stripped))
	}))
	err = store.Register(settleContext(t, settleTime), &grant)
	if !errors.Is(err, ErrUnacceptedGrant) || !errors.Is(err, tokenadmin.ErrStoreUnavailable) {
		t.Errorf("Register = %v; a grant stored without its publish headers is dead and must not be reported as issued", err)
	}
	if _, found, err := leaderGet(t.Context(), l.raw, natsjs.LocalAPIPrefix, StreamName, keyOf(grant.ID)); found || err != nil {
		t.Errorf("the refused record stayed in the bucket: found %v, err %v", found, err)
	}
}

func TestARefusedRecordThatCannotBeWithdrawnIsUnknown(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	grant := testGrant(t, 36)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	stripped := fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"hdrs":%q,"data":%q,"time":"2026-11-22T00:00:00Z"}}`,
		keyOf(grant.ID),
		base64.StdEncoding.EncodeToString([]byte("NATS/1.0\r\nNats-Msg-Id: "+string(grant.ID)+"\r\n\r\n")),
		base64.StdEncoding.EncodeToString(value),
	)
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		switch {
		case strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix):
			return natsjstest.Answer([]byte(stripped))
		case strings.HasPrefix(f.Subject, natsjstest.StreamPurgeAPIPrefix):
			return natsjstest.Drop()
		default:
			return natsjstest.Forward()
		}
	})
	err = store.Register(settleContext(t, settleTime), &grant)
	if !errors.Is(err, ErrUnacceptedGrant) ||
		!errors.Is(err, tokenadmin.ErrOutcomeUnknown) ||
		errors.Is(err, tokenadmin.ErrStoreUnavailable) {
		t.Errorf("Register = %v; a refused record that may remain must be compensated", err)
	}
}

func TestAWithdrawalWhileOurPublishMayLandIsUnknown(t *testing.T) {
	l := startLossy(t)
	grant := testGrant(t, 26)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	if _, err := l.js.Publish(t.Context(), keyOf(grant.ID), value); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	store := openStore(t, l.conn)
	l.proxy.Intercept(once(subjectPrefix, natsjstest.LoseReply))
	err = store.Register(settleContext(t, settleTime), &grant)
	if !errors.Is(err, ErrUnacceptedGrant) ||
		!errors.Is(err, tokenadmin.ErrOutcomeUnknown) ||
		errors.Is(err, tokenadmin.ErrStoreUnavailable) {
		t.Errorf("Register = %v; after a lost reply our publish may still land, so nothing is proven", err)
	}
}

func TestADuplicateOfARefusedRecordIsUnknown(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	grant := testGrant(t, 27)
	value, err := encodeEntry(&grant)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	duplicate := []byte(`{"stream":"` + StreamName + `","seq":1,"duplicate":true}`)
	stripped := fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"hdrs":%q,"data":%q,"time":"2026-11-22T00:00:00Z"}}`,
		keyOf(grant.ID),
		base64.StdEncoding.EncodeToString([]byte("NATS/1.0\r\nNats-Msg-Id: "+string(grant.ID)+"\r\n\r\n")),
		base64.StdEncoding.EncodeToString(value),
	)
	l.proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		switch {
		case strings.HasPrefix(f.Subject, subjectPrefix):
			return natsjstest.Answer(duplicate)
		case strings.HasPrefix(f.Subject, natsjstest.StreamMsgGetAPIPrefix):
			return natsjstest.Answer([]byte(stripped))
		default:
			return natsjstest.Forward()
		}
	})
	err = store.Register(settleContext(t, settleTime), &grant)
	if !errors.Is(err, ErrUnacceptedGrant) || !errors.Is(err, tokenadmin.ErrOutcomeUnknown) {
		t.Errorf("Register = %v; a deduplicated attempt may still have a twin in flight", err)
	}
}

func TestAForeignGrantSeenAfterAFreshPublishIsTaken(t *testing.T) {
	l := startLossy(t)
	store := openStore(t, l.conn)
	grant := testGrant(t, 28)
	other := grant
	other.Tenant = "bank"
	value, err := encodeEntry(&other)
	if err != nil {
		t.Fatalf("encodeEntry: %v", err)
	}
	header := "NATS/1.0\r\nNats-Msg-Id: " + string(grant.ID) +
		"\r\nNats-Expected-Stream: " + StreamName +
		"\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n"
	foreign := fmt.Sprintf(`{"message":{"subject":%q,"seq":1,"hdrs":%q,"data":%q,"time":"2026-11-22T00:00:00Z"}}`,
		keyOf(grant.ID),
		base64.StdEncoding.EncodeToString([]byte(header)),
		base64.StdEncoding.EncodeToString(value),
	)
	l.proxy.Intercept(once(natsjstest.StreamMsgGetAPIPrefix, func() natsjstest.Verdict {
		return natsjstest.Answer([]byte(foreign))
	}))
	if err := store.Register(settleContext(t, settleTime), &grant); !errors.Is(err, tokenadmin.ErrIDTaken) {
		t.Errorf("Register = %v; a grant of another tenant under the key is not our success", err)
	}
}
