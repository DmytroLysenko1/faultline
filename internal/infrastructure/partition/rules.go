package partition

import (
	"errors"
	"log/slog"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

const eventRestoreFailed = "checkpoint.restore_failed"

func Rules() []rolestack.Rule {
	return []rolestack.Rule{
		{
			Applies: restoreFailed,
			Outcome: restoreOutcome,
		},
	}
}

func restoreFailed(seen *rolestack.Observed) bool {
	_, found := errors.AsType[*RestoreError](seen.Err)
	return found && rolestack.StartFailed(seen)
}

func restoreOutcome(seen *rolestack.Observed) rolestack.Outcome {
	outcome := rolestack.FailureOutcome(seen, rolestack.ReasonStartFailed, seen.Err)
	failure, _ := errors.AsType[*RestoreError](seen.Err)
	outcome.Event = eventRestoreFailed
	outcome.Attrs = restoreAttrs(rolestack.StageOf(seen), failure, seen.Err)
	outcome.Hint = failure.Hint
	return outcome
}

func restoreAttrs(stage string, failure *RestoreError, err error) []slog.Attr {
	return []slog.Attr{
		slog.String("stage", stage),
		rolestack.CauseAfterStage(stage, err),
		slog.Bool("discardable", failure.Discardable),
		slog.Int("attempts", failure.Attempts),
	}
}
