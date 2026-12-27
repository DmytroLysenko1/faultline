package processing_test

import (
	"context"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/application/processing/processingtest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const saveEvery = 10 * time.Second

type seenWork struct {
	Moment         string
	AppliedThrough uint64
	Unsecured      processing.FirstUnsecured
}

type watchedMoment struct {
	name    string
	prepare func(store *processingtest.CheckpointStore)
	now     time.Duration
	stamps  []time.Duration
}

type watchedFeed struct {
	t        *testing.T
	clock    *clocktest.Manual
	store    *processingtest.CheckpointStore
	pipeline *processing.Pipeline
	moments  []watchedMoment
	next     int
	last     uint64
	seen     []seenWork
}

func (f *watchedFeed) Receive(context.Context, int, time.Duration) ([]processing.Delivery, error) {
	if f.next == len(f.moments) {
		return nil, processing.ErrFeedClosed
	}
	moment := &f.moments[f.next]
	f.next++
	if moment.prepare != nil {
		moment.prepare(f.store)
	}
	stats := f.pipeline.CheckpointStats()
	f.seen = append(f.seen, seenWork{
		Moment:         moment.name,
		AppliedThrough: stats.AppliedThrough,
		Unsecured:      stats.Unsecured,
	})
	f.clock.Set(telemetrytest.Epoch().Add(moment.now))
	return f.deliveries(moment.stamps), nil
}

func (f *watchedFeed) deliveries(stamps []time.Duration) []processing.Delivery {
	made := make([]processing.Delivery, 0, len(stamps))
	for _, stamp := range stamps {
		f.last++
		received := processingtest.Pairs(f.t, f.last, 1)
		received.StampedAt = telemetrytest.Epoch().Add(stamp)
		made = append(made, processingtest.NewDeliveryAt(received, processing.Position{
			Sequence: f.last,
		}))
	}
	return made
}

func watchUnsecured(t *testing.T, moments []watchedMoment) []seenWork {
	t.Helper()
	feed := &watchedFeed{
		t:       t,
		clock:   clocktest.NewManual(telemetrytest.Epoch()),
		store:   processingtest.NewCheckpointStore(t, nil),
		moments: moments,
	}
	pipeline, err := processing.NewPipeline(feed, processingtest.NewBuilder(t), &lastPublisher{}, feed.store, feed.clock,
		processing.Cadence{
			FirePeriod:         neverFire,
			MaxHeldBytes:       publishEach,
			CheckpointInterval: saveEvery,
		})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	feed.pipeline = pipeline
	if err := pipeline.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return feed.seen
}

func TestTheFirstUnsecuredRecordKeepsBothTimes(t *testing.T) {
	var land func()
	got := watchUnsecured(t, []watchedMoment{
		{
			name:   "nothing applied",
			now:    2 * time.Second,
			stamps: []time.Duration{-5 * time.Second, -4 * time.Second},
		},
		{
			name: "two applied, the oldest counts",
			prepare: func(store *processingtest.CheckpointStore) {
				land = store.Hold()
			},
			now:    11 * time.Second,
			stamps: []time.Duration{9 * time.Second},
		},
		{
			name:   "spooled is not secured",
			now:    12 * time.Second,
			stamps: []time.Duration{10 * time.Second},
		},
		{
			name: "a later record does not hide the spooled one",
			now:  13 * time.Second,
		},
		{
			name: "secured, the next one counts",
			prepare: func(*processingtest.CheckpointStore) {
				land()
			},
			now: 14 * time.Second,
		},
		{
			name: "the next record is spooled with it",
			prepare: func(store *processingtest.CheckpointStore) {
				land = store.Hold()
			},
			now:    22 * time.Second,
			stamps: []time.Duration{20 * time.Second},
		},
		{
			name: "the second spool counts from its own first record",
			now:  23 * time.Second,
		},
		{
			name: "everything secured",
			prepare: func(*processingtest.CheckpointStore) {
				land()
			},
			now: 24 * time.Second,
		},
	})

	want := []seenWork{
		{
			Moment: "nothing applied",
		},
		{
			Moment:         "two applied, the oldest counts",
			AppliedThrough: 2,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(2 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(-5 * time.Second),
			},
		},
		{
			Moment:         "spooled is not secured",
			AppliedThrough: 3,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(2 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(-5 * time.Second),
			},
		},
		{
			Moment:         "a later record does not hide the spooled one",
			AppliedThrough: 4,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(2 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(-5 * time.Second),
			},
		},
		{
			Moment:         "secured, the next one counts",
			AppliedThrough: 4,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(12 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(10 * time.Second),
			},
		},
		{
			Moment:         "the next record is spooled with it",
			AppliedThrough: 4,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(12 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(10 * time.Second),
			},
		},
		{
			Moment:         "the second spool counts from its own first record",
			AppliedThrough: 5,
			Unsecured: processing.FirstUnsecured{
				AppliedAt: telemetrytest.Epoch().Add(12 * time.Second),
				StampedAt: telemetrytest.Epoch().Add(10 * time.Second),
			},
		},
		{
			Moment:         "everything secured",
			AppliedThrough: 5,
		},
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("unsecured work (-want +got):\n%s", diff)
	}
}

func TestUnsecuredWorkIsAgedFromItsFirstRecord(t *testing.T) {
	got := watchUnsecured(t, []watchedMoment{
		{
			name: "the first upload will be lost",
			prepare: func(store *processingtest.CheckpointStore) {
				store.LoseUploads(true)
			},
			now:    11 * time.Second,
			stamps: []time.Duration{9 * time.Second},
		},
		{
			name:   "the first upload is lost",
			now:    22 * time.Second,
			stamps: []time.Duration{20 * time.Second},
		},
		{
			name: "the second upload is lost too",
			prepare: func(store *processingtest.CheckpointStore) {
				store.LoseUploads(false)
			},
			now:    33 * time.Second,
			stamps: []time.Duration{31 * time.Second},
		},
		{
			name: "the third one lands",
			now:  34 * time.Second,
		},
	})

	lost := processing.FirstUnsecured{
		AppliedAt: telemetrytest.Epoch().Add(11 * time.Second),
		StampedAt: telemetrytest.Epoch().Add(9 * time.Second),
	}
	want := []seenWork{
		{
			Moment: "the first upload will be lost",
		},
		{
			Moment:         "the first upload is lost",
			AppliedThrough: 1,
			Unsecured:      lost,
		},
		{
			Moment:         "the second upload is lost too",
			AppliedThrough: 2,
			Unsecured:      lost,
		},
		{
			Moment:         "the third one lands",
			AppliedThrough: 3,
		},
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("unsecured work (-want +got):\n%s", diff)
	}
}

func TestARestoredLifeStartsFromItsSecuredPosition(t *testing.T) {
	restored := &straySink{
		secured: 42,
	}
	pipeline, err := processing.NewPipeline(&scriptedFeed{}, processingtest.NewBuilder(t), &lastPublisher{}, restored,
		clocktest.NewManual(telemetrytest.Epoch()),
		processing.Cadence{
			FirePeriod:         neverFire,
			MaxHeldBytes:       publishEach,
			CheckpointInterval: saveEvery,
		})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	want := processing.CheckpointStats{
		AppliedThrough: 42,
	}
	if diff := gocmp.Diff(want, pipeline.CheckpointStats()); diff != "" {
		t.Errorf("stats before the first record (-want +got):\n%s", diff)
	}
}
