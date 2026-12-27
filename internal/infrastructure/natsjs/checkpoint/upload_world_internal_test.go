package checkpoint

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	framed "github.com/DmytroLysenko1/faultline/pkg/checkpoint"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	uploadChunk    = 512
	settleWithin   = 20 * time.Second
	settlePoll     = 10 * time.Millisecond
	stopWithin     = 6 * time.Second
	tightStop      = 1500 * time.Millisecond
	firstPosition  = 10
	secondPosition = 20
	thirdPosition  = 30
	fourthPosition = 40
	chunkPrefix    = objSubjectPrefix + "checkpoints_p0" + chunkSubjectPart
	metaPrefix     = objSubjectPrefix + "checkpoints_p0" + metaSubjectPart
	pointerSubject = kvSubjectPrefix + PointerBucket + ".p0"
	bucketInfo     = "$JS.API.STREAM.INFO." + objStreamPrefix + "checkpoints_p0"
)

type fakeRetention struct {
	created time.Time
	mu      sync.Mutex
	commits []uint64
	calls   int
	refuse  int
	refusal error
	refused func()
	taken   func()
}

func (r *fakeRetention) Created() time.Time {
	return r.created
}

func (r *fakeRetention) Commit(_ context.Context, through processing.Position) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.refuse > 0 {
		r.refuse--
		if r.refused != nil {
			r.refused()
		}
		return cmp.Or(r.refusal, errInjected)
	}
	r.commits = append(r.commits, through.Sequence)
	if r.taken != nil {
		r.taken()
	}
	return nil
}

func (r *fakeRetention) committed() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.commits...)
}

func (w *world) started(t *testing.T) (*Sink, *fakeRetention) {
	t.Helper()
	return w.startedAfter(t, func() {})
}

func (w *world) startedAfter(t *testing.T, prepare func()) (*Sink, *fakeRetention) {
	t.Helper()
	if err := processingtest.LatestErr(w.store.Latest(t.Context(), testPartition)); !errors.Is(err, processing.ErrNoCheckpoint) {
		t.Fatalf("Latest: %v", err)
	}
	if _, err := w.store.Stake(t.Context()); err != nil {
		t.Fatalf("StakeEmpty: %v", err)
	}
	prepare()
	retention := &fakeRetention{created: w.streamCreated(t)}
	sink, err := w.store.Start(t.Context(), retention)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { w.stop(t) })
	return sink, retention
}

func (w *world) stop(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), stopWithin)
	defer cancel()
	w.store.shut(ctx)
	if err := w.store.awaitStop(ctx); err != nil {
		t.Errorf("Wait: %v", err)
	}
}

func checkpointImage(t *testing.T) []byte {
	t.Helper()
	limits := topologytest.Limits()
	builder, err := topology.NewBuilder(&limits, testStart)
	if err != nil {
		t.Fatalf("builder: %v", err)
	}
	var image bytes.Buffer
	if err := builder.WriteCheckpoint(&image); err != nil {
		t.Fatalf("write checkpoint: %v", err)
	}
	return image.Bytes()
}

func spoolAt(position uint64) *processing.CheckpointMeta {
	return &processing.CheckpointMeta{
		Position:   processing.Position{Partition: testPartition, Sequence: position},
		ReceivedAt: testStart,
	}
}

func spoolCheckpoint(t *testing.T, sink *Sink, position uint64, image []byte) error {
	t.Helper()
	writer, err := sink.Begin(t.Context(), spoolAt(position))
	if err != nil {
		return err
	}
	if _, err := writer.Write(image); err != nil {
		t.Fatalf("write spool: %v", err)
	}
	return writer.Close()
}

func (w *world) settled(t *testing.T, done func(stats *Stats) bool) Stats {
	t.Helper()
	var stats Stats
	waittest.EventuallyWithin(t, "the upload settled", settleWithin, func() bool {
		stats = w.store.Stats()
		return done(&stats)
	})
	return stats
}

func (w *world) spoolAndSettle(t *testing.T, sink *Sink, position uint64, done func(stats *Stats) bool) Stats {
	t.Helper()
	return w.spoolImageAndSettle(t, sink, position, checkpointImage(t), done)
}

func (w *world) spoolImageAndSettle(
	t *testing.T,
	sink *Sink,
	position uint64,
	image []byte,
	done func(stats *Stats) bool,
) Stats {
	t.Helper()
	cycles := w.store.Stats().Cycles
	if err := spoolCheckpoint(t, sink, position, image); err != nil {
		t.Fatalf("spool %d: %v", position, err)
	}
	w.settled(t, func(stats *Stats) bool {
		return stats.Cycles > cycles
	})
	stats := w.store.Stats()
	if !done(&stats) {
		t.Fatalf("the cycle of %d ended otherwise: committed through %d, %s", position, stats.CommittedThrough,
			droppedText(stats))
	}
	return stats
}

func cycled(count uint64) func(stats *Stats) bool {
	return func(stats *Stats) bool {
		return stats.Cycles == count
	}
}

func committedThrough(position uint64) func(stats *Stats) bool {
	return func(stats *Stats) bool {
		return stats.CommittedThrough == position
	}
}

func skippedFor(reason string) func(stats *Stats) bool {
	return func(stats *Stats) bool {
		return stats.Skipped[reason] > 0
	}
}

func failedFor(reason string) func(stats *Stats) bool {
	return func(stats *Stats) bool {
		return stats.Failed[reason] > 0
	}
}

func (w *world) ended(t *testing.T) error {
	t.Helper()
	select {
	case <-w.store.Done():
		return w.store.Err()
	case <-time.After(settleWithin):
		t.Fatalf("the store did not end within %s", settleWithin)
		return nil
	}
}

func (w *world) ownObjects(t *testing.T) []string {
	t.Helper()
	var held []string
	for _, subject := range w.subjects(t) {
		if nuid, chunk := strings.CutPrefix(subject, chunkPrefix); chunk {
			held = append(held, nuid)
		}
	}
	return held
}

func (w *world) ownMetas(t *testing.T) []string {
	t.Helper()
	var held []string
	for _, subject := range w.subjects(t) {
		encoded, meta := strings.CutPrefix(subject, metaPrefix)
		name, err := base64.URLEncoding.DecodeString(encoded)
		if !meta || err != nil {
			continue
		}
		if epoch, _, named := parseName(string(name)); named && epoch == testEpoch {
			held = append(held, string(name))
		}
	}
	return held
}

func isChunk(f *natsjstest.Frame) bool {
	return (f.Op == "PUB" || f.Op == "HPUB") && strings.HasPrefix(f.Subject, chunkPrefix)
}

func isMeta(f *natsjstest.Frame) bool {
	return (f.Op == "PUB" || f.Op == "HPUB") && strings.HasPrefix(f.Subject, metaPrefix)
}

func isChunkCount(f *natsjstest.Frame) bool {
	return f.Subject == bucketInfo && bytes.Contains(f.Payload, []byte(`"subjects_filter":"`+chunkPrefix))
}

func (w *world) assertInvariants(t *testing.T, retention *fakeRetention, kept int) {
	t.Helper()
	kept += int(w.store.Stats().Pending)
	value, _ := w.pointer(t)
	if value.Current == nil {
		if len(retention.committed()) > 0 || len(w.ownObjects(t)) > kept || len(w.ownMetas(t)) > kept {
			t.Errorf("no current, commits %v, objects %v, metas %v", retention.committed(), w.ownObjects(t),
				w.ownMetas(t))
		}
		return
	}
	for _, through := range retention.committed() {
		if through > value.Current.Position {
			t.Errorf("commit through %d is past the current %d", through, value.Current.Position)
		}
	}
	w.assertReadsBack(t, value.Current)
	held := 1 + kept
	if value.Previous != nil {
		held++
	}
	if objects := w.ownObjects(t); len(objects) > held {
		t.Errorf("the bucket holds %d objects %v, want at most %d", len(objects), objects, held)
	}
	if metas := w.ownMetas(t); len(metas) > held {
		t.Errorf("the bucket holds %d metas of this epoch %v, want at most %d", len(metas), metas, held)
	}
}

func (w *world) assertReadsBack(t *testing.T, current *objectRef) {
	t.Helper()
	info, err := w.objects.GetInfo(t.Context(), current.Name)
	if err != nil {
		t.Fatalf("info of the current %s: %v", current.Name, err)
	}
	reader := w.store.readerWith(t.Context(), info, missingIsCorrupt)
	if err := errors.Join(framed.Walk(reader, topology.CheckpointSections()...), reader.Close()); err != nil {
		t.Errorf("the current %s does not read back: %v", current.Name, err)
	}
}

func (w *world) objectInfo(t *testing.T, name string) *jetstream.ObjectInfo {
	t.Helper()
	info, err := w.objects.GetInfo(t.Context(), name)
	if err != nil {
		t.Fatalf("info of %s: %v", name, err)
	}
	return info
}
