package checkpoint

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const (
	unreadableMetaName = "9-1"
	unparsedName       = "operator-notes"
)

func TestAFailedSweepLeavesTheStakeStanding(t *testing.T) {
	w := startWorld(t)
	_, _ = w.restorable(t)
	w.once(w.isBucketInfo, natsjstest.Drop())

	_, err := w.store.Stake(t.Context())

	if got, _ := w.pointer(t); err != nil || got.Epoch != testEpoch {
		t.Fatalf("Stake: err = %v, epoch %d; want a standing stake", err, got.Epoch)
	}
	if got := w.store.Stats(); got.SweepFailures != 1 || got.LastSweepError != "timeout" {
		t.Errorf("stats %+v, want the sweep failure counted", got)
	}
}

func TestAnUnreadableMetaKeepsEveryChunkWithoutAMeta(t *testing.T) {
	tests := []struct {
		name string
		args unreadableMeta
	}{
		{
			name: "a description that is no JSON",
			args: unreadableMeta{
				subject: func(w *world) string {
					return w.metaSubject(unreadableMetaName)
				},
				body: "{not json",
			},
		},
		{
			name: "a name that is not encoded",
			args: unreadableMeta{
				subject: func(w *world) string {
					return w.store.subjectPrefix() + metaSubjectPart + "not-encoded"
				},
				body: `{"nuid":"OLD"}`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertChunksKept(t, tt.args)
		})
	}
}

type unreadableMeta struct {
	subject func(w *world) string
	body    string
}

func assertChunksKept(t *testing.T, unreadable unreadableMeta) {
	t.Helper()
	w := startWorld(t)
	stale := w.putObject(t, olderEpoch, 20, imageOf(9))
	_, _ = w.restorable(t)
	w.publishRaw(t, unreadable.subject(w), []byte(unreadable.body))
	orphan := w.store.chunkSubject("OLD")
	if _, err := w.operator.Publish(t.Context(), orphan, imageOf(9)); err != nil {
		t.Fatalf("publish orphan: %v", err)
	}
	published := w.lastTime(t, orphan)
	w.store.clock = clocktest.Fixed{
		At: published.Add(time.Hour + w.options.orphanAge()),
	}

	if _, err := w.store.Stake(t.Context()); err != nil {
		t.Fatalf("Stake: %v", err)
	}

	subjects := w.subjects(t)
	if slices.Contains(subjects, w.metaSubject(stale.Name)) {
		t.Errorf("the stale object %s was not swept", stale.Name)
	}
	if !slices.Contains(subjects, orphan) {
		t.Error("an old chunk was swept although a meta could not be read")
	}
	got := w.store.Stats()
	if got.UnreadableMeta != 1 || got.LastSweepError != "unreadable_meta" {
		t.Errorf("stats %+v, want one unreadable meta reported", got)
	}
}

func TestAStaleMetaThatNamesEveryObjectLeavesTheCurrentCheckpoint(t *testing.T) {
	w := startWorld(t)
	stale := w.putObject(t, olderEpoch, 20, imageOf(9))
	current, _ := w.restorable(t)
	w.publishRaw(t, w.metaSubject(stale.Name), []byte(`{"nuid":">"}`))

	if _, err := w.store.Stake(t.Context()); err != nil {
		t.Fatalf("Stake: %v", err)
	}

	if !slices.Contains(w.subjects(t), w.store.chunkSubject(current.NUID)) {
		t.Error("the sweep removed the chunks of the current checkpoint")
	}
	if got := w.store.Stats(); got.UnreadableMeta != 1 {
		t.Errorf("stats %+v, want one unreadable meta reported", got)
	}
}

func TestASweepKeepsAnObjectWhoseNameDoesNotParse(t *testing.T) {
	w := startWorld(t)
	if _, err := w.objects.PutBytes(t.Context(), unparsedName, imageOf(9)); err != nil {
		t.Fatalf("put %s: %v", unparsedName, err)
	}
	_, _ = w.restorable(t)

	if _, err := w.store.Stake(t.Context()); err != nil {
		t.Fatalf("Stake: %v", err)
	}

	if !slices.Contains(w.subjects(t), w.metaSubject(unparsedName)) {
		t.Errorf("the sweep removed %q, whose name tells no epoch", unparsedName)
	}
}

func isChunkPurge(f *natsjstest.Frame) bool {
	return isPurge(f) && strings.Contains(string(f.Payload), chunkSubjectPart)
}

func TestAMetaSweptBeforeItsChunksFailedIsStillCounted(t *testing.T) {
	w := startWorld(t)
	stale := w.putObject(t, olderEpoch, 20, imageOf(9))
	_, _ = w.restorable(t)
	w.once(isChunkPurge, natsjstest.Answer([]byte(natsjstest.UnavailableAnswer)))

	if _, err := w.store.Stake(t.Context()); err != nil {
		t.Fatalf("Stake: %v", err)
	}

	got := w.store.Stats()
	want := []uint64{1, stale.Size, 1}
	if diff := cmp.Diff(want, []uint64{got.SweptObjects, got.SweptBytes, got.SweepFailures}); diff != "" {
		t.Errorf("swept objects, bytes, failures (-want +got):\n%s", diff)
	}
}
