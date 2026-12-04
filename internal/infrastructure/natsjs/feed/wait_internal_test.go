package feed

import (
	"context"
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/ctxtime"
)

func TestAWaitCutBeforeTheFeedStopsAbandonsTheStep(t *testing.T) {
	running := &Feed{
		done: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := running.Wait(ctx)

	if !errors.Is(err, ctxtime.ErrStepAbandoned) || !errors.Is(err, context.Canceled) {
		t.Errorf("Wait = %v, want the step abandoned on the canceled context", err)
	}
}
