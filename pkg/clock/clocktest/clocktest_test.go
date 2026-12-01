package clocktest_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/clock/clocktest"
)

const step = time.Second

var epoch = time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)

func TestAFixedClockNeverMoves(t *testing.T) {
	fixed := clocktest.Fixed{
		At: epoch,
	}
	got := []time.Time{fixed.Now(), fixed.Now()}
	if diff := cmp.Diff([]time.Time{epoch, epoch}, got); diff != "" {
		t.Errorf("readings mismatch (-want +got):\n%s", diff)
	}
}

func TestATickingClockMovesOneStepOnEveryReading(t *testing.T) {
	ticking := &clocktest.Ticking{
		At:   epoch,
		Step: step,
	}
	got := []time.Time{ticking.Now(), ticking.Now()}
	want := []time.Time{epoch.Add(step), epoch.Add(2 * step)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("readings mismatch (-want +got):\n%s", diff)
	}
}

func TestASteppingClockMovesOneStepOnlyWhenAdvanced(t *testing.T) {
	stepping := &clocktest.Stepping{
		At:   epoch,
		Step: step,
	}
	got := []time.Time{stepping.Now(), stepping.Now()}
	stepping.Advance()
	got = append(got, stepping.Now())
	want := []time.Time{epoch, epoch, epoch.Add(step)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("readings mismatch (-want +got):\n%s", diff)
	}
}

func TestAManualClockMovesOnlyWhenTold(t *testing.T) {
	manual := clocktest.NewManual(epoch)
	got := []time.Time{manual.Now()}
	manual.Advance(step)
	got = append(got, manual.Now())
	manual.Set(epoch.Add(-step))
	got = append(got, manual.Now(), manual.Now())
	want := []time.Time{epoch, epoch.Add(step), epoch.Add(-step), epoch.Add(-step)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("readings mismatch (-want +got):\n%s", diff)
	}
}

func TestAManualClockIsSafeToMoveWhileItIsRead(t *testing.T) {
	manual := clocktest.NewManual(epoch)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for range 100 {
				manual.Now()
			}
		})
	}
	for range 100 {
		manual.Advance(step)
	}
	readers.Wait()
	if diff := cmp.Diff(epoch.Add(100*step), manual.Now()); diff != "" {
		t.Errorf("final reading mismatch (-want +got):\n%s", diff)
	}
}
