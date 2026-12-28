package stream_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

type ringEdges struct {
	OldestAccepted   time.Time
	FirstLive        time.Time
	FirstPastHorizon time.Time
}

func ringAt(mark time.Time) ringEdges {
	return ringEdges{
		OldestAccepted:   config.OldestAccepted(mark),
		FirstLive:        config.FirstLive(mark).Start,
		FirstPastHorizon: config.FirstPastHorizon(mark).Start,
	}
}

func TestTheEdgesOfTheRingFollowTheMark(t *testing.T) {
	want := []ringEdges{
		{
			OldestAccepted:   at(-30 * time.Second),
			FirstLive:        at(-30 * time.Second),
			FirstPastHorizon: at(60 * time.Second),
		},
		{
			OldestAccepted:   at(-20*time.Second - 1),
			FirstLive:        at(-30 * time.Second),
			FirstPastHorizon: at(60 * time.Second),
		},
		{
			OldestAccepted:   at(-20 * time.Second),
			FirstLive:        at(-20 * time.Second),
			FirstPastHorizon: at(70 * time.Second),
		},
	}
	got := []ringEdges{ringAt(at(0)), ringAt(at(10*time.Second - 1)), ringAt(at(10 * time.Second))}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("edges at 0 s, just before 10 s and at 10 s (-want +got):\n%s", diff)
	}
}

func TestTheWindowsKeepTheEdgesTheConfigNames(t *testing.T) {
	r := newRun(t, false)
	openAt(r, at(0))
	edges := ringAt(at(0))
	begin(r.windows, stream.Mark{
		Time:  at(0),
		Known: true,
	}, at(0))
	placed := func(eventAt time.Time) stream.Placement {
		_, placement, _ := r.windows.Locate(1, eventAt)
		return placement
	}

	want := [2]stream.Placement{stream.PlacementDroppedLate, stream.PlacementLate}
	got := [2]stream.Placement{placed(edges.OldestAccepted.Add(-1)), placed(edges.OldestAccepted)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("just before the oldest accepted moment and at it (-want +got):\n%s", diff)
	}
	placed(edges.FirstPastHorizon.Add(-1))
	inside := r.windows.Stats().Reassigned
	placed(edges.FirstPastHorizon)
	if past := r.windows.Stats().Reassigned; inside != 0 || past != 1 {
		t.Errorf("%d events before the end of the ring and %d at it left their window, want 0 and 1", inside, past-inside)
	}
}
