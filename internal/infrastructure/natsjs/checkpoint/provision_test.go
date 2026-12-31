package checkpoint_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	wantDuplicates   = 2 * time.Minute
	oversizeFactor   = 4
	filledChunk      = 512 << 10
	filledChunks     = 100
	chunkSubject     = "$O.checkpoints_p0.C.zz-filled"
	provisionedRatio = 4.0
	leftSpool        = "left-by-a-crash.spool"
	usedField        = "used"

	cappedPointerBytes = 1 << 20
	unlimitedBytes     = -1

	provisionerUser = "provisioner"
	noUpdateUser    = "no-update"
	streamUpdateAPI = "$JS.API.STREAM.UPDATE.>"
	repeatBudget    = 3 * time.Second
)

type bucketShape struct {
	MaxBytes   int64
	Duplicates time.Duration
}

func (l *live) shape(t *testing.T, name string) bucketShape {
	t.Helper()
	stream, err := l.js.Stream(t.Context(), name)
	if err != nil {
		t.Fatalf("stream %s: %v", name, err)
	}
	config := stream.CachedInfo().Config
	return bucketShape{
		MaxBytes:   config.MaxBytes,
		Duplicates: config.Duplicates,
	}
}

func (l *live) provision(t *testing.T) []natsjs.Drift {
	t.Helper()
	overused, err := checkpoint.Provision(t.Context(), l.conn, l.options)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	return overused
}

func (l *live) fill(t *testing.T) int64 {
	t.Helper()
	chunk := make([]byte, filledChunk)
	for range filledChunks {
		if _, err := l.js.Publish(t.Context(), chunkSubject, chunk); err != nil {
			t.Fatalf("publish a chunk: %v", err)
		}
	}
	stream, err := l.js.Stream(t.Context(), objectStream)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	return int64(stream.CachedInfo().State.Bytes)
}

func TestProvisionSetsOversizedCheckpointToWant(t *testing.T) {
	l := startLive(t, singleNode)
	l.provision(t)
	l.changeStream(t, &streamChange{
		stream: objectStream,
		change: func(c *jetstream.StreamConfig) {
			c.MaxBytes = oversizeFactor * bucketBytes
			c.Duplicates = oversizeFactor * wantDuplicates
		},
	})

	overused := l.provision(t)

	want := bucketShape{
		MaxBytes:   bucketBytes,
		Duplicates: wantDuplicates,
	}
	if diff := cmp.Diff(want, l.shape(t, objectStream)); diff != "" || len(overused) > 0 {
		t.Errorf("bucket after provision (-want +got):\n%s; over used %+v", diff, overused)
	}
}

func TestProvisionRaisesAShortCheckpointToWant(t *testing.T) {
	l := startLive(t, singleNode)
	l.provision(t)
	l.changeStream(t, &streamChange{
		stream: objectStream,
		change: func(c *jetstream.StreamConfig) {
			c.MaxBytes = bucketBytes / oversizeFactor
			c.Duplicates = wantDuplicates / oversizeFactor
		},
	})

	l.provision(t)

	want := bucketShape{
		MaxBytes:   bucketBytes,
		Duplicates: wantDuplicates,
	}
	if diff := cmp.Diff(want, l.shape(t, objectStream)); diff != "" {
		t.Errorf("bucket after provision (-want +got):\n%s", diff)
	}
}

func TestProvisionKeepsCheckpointUsedAboveWant(t *testing.T) {
	l := startLive(t, singleNode)
	l.options.MaxBytes = oversizeFactor * bucketBytes
	l.provision(t)
	used := l.fill(t)
	l.options.MaxBytes = bucketBytes

	overused := l.provision(t)

	wantOverused := []natsjs.Drift{{
		Stream: objectStream,
		Field:  "used",
		Want:   strconv.Itoa(bucketBytes),
		Got:    strconv.FormatInt(used, 10),
		Ratio:  float64(used) / bucketBytes,
	}}
	if diff := cmp.Diff(wantOverused, overused); diff != "" {
		t.Errorf("over used (-want +got):\n%s", diff)
	}
	if got := l.shape(t, objectStream).MaxBytes; got != oversizeFactor*bucketBytes {
		t.Errorf("max bytes = %d, want %d kept above the %d used", got, oversizeFactor*bucketBytes, used)
	}
}

func TestProvisionFitsABucketAnotherProvisionCreatedInBetween(t *testing.T) {
	l := startLive(t, singleNode)
	l.provision(t)
	proxy := natsjstest.StartProxy(t, l.cluster.URLs()[0])
	proxy.Intercept(natsjstest.StreamMissing(objectStream, 1))
	l.conn = natsunittest.DialAs(t, proxy.URL(), natsjstest.WriteCreds(t), provisionerUser)
	l.options.MaxBytes = oversizeFactor * bucketBytes

	l.provision(t)

	if got := l.shape(t, objectStream).MaxBytes; got != oversizeFactor*bucketBytes {
		t.Errorf("max bytes = %d, want a missed bucket raised to %d", got, oversizeFactor*bucketBytes)
	}
}

func TestAProvisionThatCreatedABucketDoesNotReadItAgain(t *testing.T) {
	l := startLive(t, singleNode)
	proxy := natsjstest.StartProxy(t, l.cluster.URLs()[0])
	reads := proxy.CountReads(objectStream)
	l.conn = natsunittest.DialAs(t, proxy.URL(), natsjstest.WriteCreds(t), provisionerUser)

	l.provision(t)

	if got := reads.Load(); got != 1 {
		t.Errorf("reads of the bucket = %d, want the one before its create", got)
	}
}

func TestProvisionThatCannotReadABucketCreatesNothing(t *testing.T) {
	for _, stream := range []string{pointerStream, objectStream} {
		t.Run(stream, func(t *testing.T) {
			l := startLive(t, singleNode)
			proxy := natsjstest.StartProxy(t, l.cluster.URLs()[0])
			proxy.Intercept(natsjstest.StreamUnreadable(stream))
			l.conn = natsunittest.DialAs(t, proxy.URL(), natsjstest.WriteCreds(t), provisionerUser)

			_, err := checkpoint.Provision(t.Context(), l.conn, l.options)

			_, created := natsjstest.StreamInfo(t, l.cluster.URLs()[0], stream)
			if created || !natsjs.HasCode(err, natsjstest.CodeStreamUnreadable) {
				t.Errorf("Provision = %v, bucket created %t, want the failed read and no bucket", err, created)
			}
		})
	}
}

func TestProvisionShrinksACheckpointToExactlyWhatItHolds(t *testing.T) {
	l := startLive(t, singleNode)
	l.options.MaxBytes = oversizeFactor * bucketBytes
	l.provision(t)
	used := l.fill(t)
	l.options.MaxBytes = used

	overused := l.provision(t)

	if diff := cmp.Diff([]natsjs.Drift(nil), overused); diff != "" {
		t.Errorf("over used (-want +got):\n%s", diff)
	}
	if got := l.shape(t, objectStream).MaxBytes; got != used {
		t.Errorf("max bytes = %d, want %d — exactly what the bucket holds", got, used)
	}
}

func TestProvisionFitsUnlimitedLimits(t *testing.T) {
	tests := []struct {
		name   string
		stream string
		args   int64
		want   int64
	}{
		{
			name:   "a capped pointer bucket",
			stream: pointerStream,
			args:   cappedPointerBytes,
			want:   unlimitedBytes,
		},
		{
			name:   "an unlimited object bucket",
			stream: objectStream,
			args:   unlimitedBytes,
			want:   bucketBytes,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := startLive(t, singleNode)
			l.provision(t)
			changed(tt.stream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = tt.args
			})(t, l)

			l.provision(t)

			if got := l.shape(t, tt.stream).MaxBytes; got != tt.want {
				t.Errorf("%s max bytes after provision = %d, want %d", tt.stream, got, tt.want)
			}
		})
	}
}

func TestProvisionNeedsNoOwner(t *testing.T) {
	l := startLive(t, singleNode)
	l.options.Epoch = 0
	l.options.SpoolDir = ""
	l.options.LeaseTTL = 0

	l.provision(t)

	if got := l.shape(t, objectStream).MaxBytes; got != bucketBytes {
		t.Errorf("max bytes = %d, want %d", got, bucketBytes)
	}
}

func TestProvisionRefusesWhatTheBucketsCannotHold(t *testing.T) {
	tests := []struct {
		name    string
		args    func(*checkpoint.Options)
		wantErr error
	}{
		{
			name: "a partition outside the topology",
			args: func(o *checkpoint.Options) {
				o.Partition = 1
			},
			wantErr: checkpoint.ErrInvalidOptions,
		},
		{
			name: "no bucket bytes",
			args: func(o *checkpoint.Options) {
				o.MaxBytes = 0
			},
			wantErr: checkpoint.ErrInvalidOptions,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := startLive(t, singleNode)
			tt.args(l.options)

			_, err := checkpoint.Provision(t.Context(), l.conn, l.options)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Provision: err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestAProvisionedOpenOnlyChecksTheBuckets(t *testing.T) {
	tests := []struct {
		name      string
		args      func(*testing.T, *live)
		wantNotes []natsjs.Drift
		wantErr   error
	}{
		{
			name: "the buckets provision set",
		},
		{
			name: "no buckets",
			args: func(t *testing.T, l *live) {
				deleteStream(t, l, objectStream)
				deleteStream(t, l, pointerStream)
			},
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "no object bucket",
			args: func(t *testing.T, l *live) {
				deleteStream(t, l, objectStream)
			},
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "smaller max bytes",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = bucketBytes - 1
			}),
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "shorter duplicates",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.Duplicates = wantDuplicates - time.Second
			}),
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "shorter pointer duplicates",
			args: changed(pointerStream, func(c *jetstream.StreamConfig) {
				c.Duplicates = wantDuplicates - time.Second
			}),
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "larger max bytes",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = oversizeFactor * bucketBytes
			}),
			wantNotes: []natsjs.Drift{{
				Stream: objectStream,
				Field:  "max_bytes",
				Want:   "41943040",
				Got:    "167772160",
				Ratio:  provisionedRatio,
			}},
		},
		{
			name: "longer duplicates",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.Duplicates = oversizeFactor * wantDuplicates
			}),
			wantNotes: []natsjs.Drift{{
				Stream: objectStream,
				Field:  "duplicates",
				Want:   "2m0s",
				Got:    "8m0s",
				Ratio:  provisionedRatio,
			}},
		},
		{
			name: "a capped pointer bucket",
			args: changed(pointerStream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = cappedPointerBytes
			}),
			wantErr: checkpoint.ErrNotProvisioned,
		},
		{
			name: "an unlimited object bucket",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = unlimitedBytes
			}),
			wantNotes: []natsjs.Drift{{
				Stream: objectStream,
				Field:  "max_bytes",
				Want:   "41943040",
				Got:    "-1",
			}},
		},
		{
			name: "direct reads",
			args: changed(objectStream, func(c *jetstream.StreamConfig) {
				c.AllowDirect = true
			}),
			wantErr: checkpoint.ErrBucketDrift,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := startLive(t, singleNode)
			l.provision(t)
			if tt.args != nil {
				tt.args(t, l)
			}

			_, notes, err := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Open: err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.wantNotes, notes); diff != "" {
				t.Errorf("notes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestABucketWithAMaxAgeIsRefusedAndLeftAsItIs(t *testing.T) {
	for _, name := range []string{pointerStream, objectStream} {
		t.Run(name, func(t *testing.T) {
			l := startLive(t, singleNode)
			l.provision(t)
			natsjstest.DriftMaxAge(t, l.cluster.URLs()[0], name)

			_, provisioned := checkpoint.Provision(t.Context(), l.conn, l.options)
			_, _, opened := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options)

			want := "checkpoint bucket configuration drifted: " + name + " has max age 1h0m0s; want 0s"
			for step, err := range map[string]error{
				"Provision": provisioned,
				"Open":      opened,
			} {
				if !errors.Is(err, checkpoint.ErrBucketDrift) || !strings.Contains(err.Error(), want) {
					t.Errorf("%s: err = %v, want %q", step, err, want)
				}
			}
		})
	}
}

func TestAnImageWithALargerCheckpointNeedsProvisionBeforeItOpens(t *testing.T) {
	l := startLive(t, singleNode)
	l.provision(t)
	l.options.MaxBytes++

	_, _, err := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options)
	if !errors.Is(err, checkpoint.ErrNotProvisioned) {
		t.Fatalf("Open on the bucket of the old image: err = %v, want %v", err, checkpoint.ErrNotProvisioned)
	}

	l.provision(t)
	_, notes, err := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options)
	if err != nil || len(notes) != 0 {
		t.Fatalf("Open after provision: notes %v, err %v", notes, err)
	}
}

func TestAProvisionedOpenRemovesTheSpoolsAnEarlierRunLeft(t *testing.T) {
	l := startLive(t, singleNode)
	l.provision(t)
	left := filepath.Join(l.options.SpoolDir, leftSpool)
	filetest.WriteAt(t, left, []byte(leftSpool))

	if _, _, err := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options); err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := os.Stat(left); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("spool %s after the open: err = %v, want it removed", left, err)
	}
}

func TestAnOpenThatMustNotCreateTheBucketsCreatesNothing(t *testing.T) {
	l := startLive(t, singleNode)

	_, _, err := checkpoint.Open(t.Context(), l.conn, natsjstest.Held{}, l.options)

	if !errors.Is(err, checkpoint.ErrNotProvisioned) {
		t.Fatalf("Open: err = %v, want %v", err, checkpoint.ErrNotProvisioned)
	}
	for _, name := range []string{objectStream, pointerStream} {
		if _, err := l.js.Stream(t.Context(), name); !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Errorf("stream %s: err = %v, want it not created", name, err)
		}
	}
}

func TestAProvisionedOpenThatCannotReachNATSIsUnavailableForProcessing(t *testing.T) {
	l := startLive(t, singleNode)
	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()

	_, _, err := checkpoint.Open(expired, l.conn, natsjstest.Held{}, l.options)

	if !errors.Is(err, processing.ErrCheckpointUnavailable) {
		t.Fatalf("Open: err = %v, want %v", err, processing.ErrCheckpointUnavailable)
	}
}

func changed(stream string, change func(*jetstream.StreamConfig)) func(*testing.T, *live) {
	return func(t *testing.T, l *live) {
		l.changeStream(t, &streamChange{
			stream: stream,
			change: change,
		})
	}
}

func deleteStream(t *testing.T, l *live, name string) {
	t.Helper()
	if err := l.js.DeleteStream(t.Context(), name); err != nil {
		t.Fatalf("delete %s: %v", name, err)
	}
}

func TestARepeatedProvisionLeavesAnOverusedBucketUntouched(t *testing.T) {
	cluster := natsjstest.Start(t, singleNode, natsjstest.WithAuth(natsjstest.NamedAuth{
		RightsOf: noUpdateRights,
	}))
	provisioner := dialAs(t, cluster, provisionerUser)
	options := liveOptions(singleNode)
	options.MaxBytes = oversizeFactor * bucketBytes
	if _, err := checkpoint.Provision(t.Context(), provisioner, options); err != nil {
		t.Fatalf("first Provision: %v", err)
	}
	fillBucket(t, provisioner)
	options.MaxBytes = bucketBytes
	ctx, cancel := context.WithTimeout(t.Context(), repeatBudget)
	defer cancel()

	notes, err := checkpoint.Provision(ctx, dialAs(t, cluster, noUpdateUser), options)

	if err != nil {
		t.Fatalf("a repeated Provision wrote to a bucket it keeps as is: %v", err)
	}
	if len(notes) != 1 || notes[0].Field != usedField {
		t.Errorf("notes = %v, want one note on what the bucket holds", notes)
	}
}

func fillBucket(t *testing.T, conn *natsjs.Conn) {
	t.Helper()
	js, err := jetstream.New(conn.Control.NATS)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	chunk := make([]byte, filledChunk)
	for range filledChunks {
		if _, err := js.Publish(t.Context(), chunkSubject, chunk); err != nil {
			t.Fatalf("publish a chunk: %v", err)
		}
	}
}

func noUpdateRights(clientName string) (natsjstest.Rights, bool) {
	if strings.HasPrefix(clientName, noUpdateUser) {
		return natsjstest.Rights{
			PublishDeny: []string{streamUpdateAPI},
		}, true
	}
	return natsjstest.Rights{}, strings.HasPrefix(clientName, provisionerUser)
}

func dialAs(t *testing.T, cluster *natsjstest.Cluster, user string) *natsjs.Conn {
	t.Helper()
	return natsunittest.DialAs(t, cluster.URLs()[0], natsjstest.WriteCreds(t), user)
}
