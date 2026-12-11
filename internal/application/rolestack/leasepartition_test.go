package rolestack

import (
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

func TestTheLeaseLineNamesALaterPartitionOnEveryPath(t *testing.T) {
	leaseExit := &UnitExitError{
		Component: "p7/lease",
		Err:       ErrLeaseGone,
	}
	unitExit := &UnitExitError{
		Component: "a/run",
		Err:       ErrA,
	}
	awaitLease := &StageError{
		Stage: "journal/await_streams",
		Err:   fmt.Errorf("await streams: %w", leaseExit),
	}
	tests := []struct {
		name string
		got  func() string
	}{
		{"rule 1", func() string {
			return logtest.AttrValue(Classify(nil, &Observed{
				Stage: stageServing,
				Cause: leaseExit,
				Unit:  leaseExit,
			}).Attrs, "partition")
		}},
		{"rule 2a", func() string {
			seen := &Observed{
				Stage: "journal",
				Err:   awaitLease,
				Cause: leaseExit,
				Unit:  unitExit,
			}
			return logtest.AttrValue(Classify(nil, seen).Attrs, "partition")
		}},
		{"the late line", func() string {
			return leaseLossIn(keptLeaseExit{
				err: leaseExit,
			}, stageServing, nil).partition
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			difftest.Assert(t, "partition", "p7", tt.got())
		})
	}
}

func TestTheLeaseBranchNamesThePartitionNotAnEarlierSource(t *testing.T) {
	unitExit := &UnitExitError{
		Component: "a/run",
		Err:       ErrA,
	}
	err := errors.Join(&StageError{
		Stage: "a/step",
		Err:   ErrA,
	}, ErrStakeLease)
	seen := &Observed{
		Stage: "a",
		Err:   err,
		Cause: unitExit,
		Unit:  unitExit,
	}
	difftest.Assert(t, "partition", "p0", logtest.AttrValue(Classify(nil, seen).Attrs, "partition"))
}

func TestALeaseExitBeforeTheSnapshotBeatsALeaseStopFailure(t *testing.T) {
	leaseExit := &UnitExitError{
		Component: "p0/lease",
		Err:       ErrLeaseGone,
	}
	failures := []StopFailure{
		{
			Layer: "p0",
			Err:   errOrderStopLease,
		},
	}
	got := leaseLossIn(keptLeaseExit{
		err:            leaseExit,
		beforeSnapshot: true,
	}, "a", failures)
	want := &leaseLoss{
		stage:     "a",
		partition: "p0",
		err:       leaseExit,
	}
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(leaseLoss{}), cmpopts.EquateErrors()); diff != "" {
		t.Errorf("loss (-want +got):\n%s", diff)
	}
}
