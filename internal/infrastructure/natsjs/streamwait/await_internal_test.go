package streamwait

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	singleNode       = 1
	refusals         = 3
	notesStream      = "SPANS_P0"
	notesField       = "max_bytes"
	notesWant        = "1024"
	notesGot         = "2048"
	notesRatio       = 2.0
	waitStreamsEvent = "nats.streams_not_ready"
	notProvisioned   = "open: lease bucket is not provisioned"
)

var errNotProvisioned = fmt.Errorf("open: %w", lease.ErrNotProvisioned)

type step struct {
	verified natsjs.Verification
	err      error
}

type awaited struct {
	Calls  int
	Paused time.Duration
	Waits  []map[string]any
	Notes  []map[string]any
}

func TestAwaitKeepsWaitingOnlyOnWhatProvisionFixesAndLogsTheNotesItAccepts(t *testing.T) {
	notes := natsjs.Verification{
		Notes: []natsjs.Drift{
			{
				Stream: notesStream,
				Field:  notesField,
				Want:   notesWant,
				Got:    notesGot,
				Ratio:  notesRatio,
			},
			{
				Stream: notesStream,
				Field:  notesField,
				Want:   notesWant,
				Got:    notesWant,
			},
		},
	}
	tests := []struct {
		name    string
		args    []step
		want    awaited
		wantErr error
	}{
		{
			name: "an unprovisioned bucket pauses after each refusal, warns once, then logs each accepted note",
			args: []step{
				{
					err: errNotProvisioned,
				},
				{
					err: errNotProvisioned,
				},
				{
					verified: notes,
				},
			},
			want: awaited{
				Calls:  3,
				Paused: 2 * verifyPause,
				Waits: []map[string]any{
					{
						"error": notProvisioned,
						"hint":  string(Hint),
					},
				},
				Notes: []map[string]any{
					{
						"diff":     "SPANS_P0 max_bytes: want 1024, nats has 2048",
						"bucket":   notesStream,
						"want":     notesWant,
						notesField: notesGot,
						"ratio":    notesRatio,
					},
					{
						"diff":     "SPANS_P0 max_bytes: want 1024, nats has 1024",
						"bucket":   notesStream,
						"want":     notesWant,
						notesField: notesWant,
					},
				},
			},
		},
		{
			name: "an error provision cannot fix returns at once without a wait",
			args: []step{
				{
					err: errOther,
				},
			},
			want: awaited{
				Calls: 1,
			},
			wantErr: errOther,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				got, err := runAwait(t, t.Context(), tt.args)
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Await = %v, want %v", err, tt.wantErr)
				}
				difftest.Assert(t, "await", tt.want, got)
			})
		})
	}
}

func TestAwaitStopsWhenTheContextEndsDuringAPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		steps := make([]step, 0)
		for range refusals {
			steps = append(steps, step{
				err: errNotProvisioned,
			})
		}
		stopTimer := time.AfterFunc(verifyPause/2, cancel)
		defer stopTimer.Stop()
		got, err := runAwait(t, ctx, steps)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Await = %v, want %v", err, context.Canceled)
		}
		difftest.Assert(t, "calls and pause", []any{1, verifyPause / 2}, []any{got.Calls, got.Paused})
	})
}

func runAwait(t *testing.T, ctx context.Context, steps []step) (awaited, error) {
	t.Helper()
	logs := &logtest.Buffer{}
	logger := logtest.Logger(logs)
	system := clock.System{}
	calls := 0
	verify := func(context.Context) (natsjs.Verification, error) {
		next := steps[calls]
		calls++
		return next.verified, next.err
	}
	began := system.Now()
	err := Await(ctx, Waits(rolestack.NewLifecycle(logger), logger, system), rolestack.NewStreamWait(Hint), verify)
	return awaited{
		Calls:  calls,
		Paused: system.Now().Sub(began),
		Waits:  logtest.Picked(logs.All(t, waitStreamsEvent), "error", "hint"),
		Notes:  logtest.Picked(logs.All(t, EventStreamNotes), "diff", "bucket", "want", notesField, "ratio"),
	}, err
}

func TestBoundedGivesTheStepTheVerifyBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		var left time.Duration
		err := Bounded(t.Context(), func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()
			left = deadline.Sub(began)
			return errOther
		})
		if !errors.Is(err, errOther) {
			t.Fatalf("Bounded = %v, want %v", err, errOther)
		}
		difftest.Assert(t, "budget", verifyBudget, left)
	})
}

type verifiedWant struct {
	Blocking   bool
	Repairable bool
	Drift      bool
}

func TestVerifyReportsMissingStreamsAsRepairableAndProvisionedOnesAsClean(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, url))

	missing, missingErr := Verify(t.Context(), conn, rightstest.Topology())
	rightstest.EnsureStreams(t, url)
	clean, cleanErr := Verify(t.Context(), conn, rightstest.Topology())

	difftest.Assert(t, "before and after provision", []any{
		verifiedWant{
			Blocking:   true,
			Repairable: true,
			Drift:      true,
		},
		verifiedWant{},
	}, []any{
		verifiedWant{
			Blocking:   len(missing.Blocking) > 0,
			Repairable: missing.RepairedByProvision(),
			Drift:      errors.Is(missingErr, natsjs.ErrStreamDrift),
		},
		verifiedWant{
			Blocking:   len(clean.Blocking) > 0,
			Repairable: len(clean.Blocking) > 0 && clean.RepairedByProvision(),
			Drift:      errors.Is(cleanErr, natsjs.ErrStreamDrift),
		},
	})
	if cleanErr != nil {
		t.Errorf("Verify after provision = %v", cleanErr)
	}
}
