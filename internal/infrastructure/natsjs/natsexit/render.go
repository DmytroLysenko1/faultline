package natsexit

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
)

type Rendering struct {
	Stage          string
	InboxPrefixEnv string
	Rules          []rolestack.Rule
	Logger         *slog.Logger
	Prefix         string
	HintBreak      string
	FallbackHint   string
}

func Render(ctx context.Context, err error, rendering *Rendering) (rolestack.ExitCode, error) {
	outcome := rendering.outcome(err)
	if rendering.logs(&outcome) {
		rolestack.Report(ctx, rendering.Logger, &outcome)
		return outcome.Code, nil
	}
	return outcome.Code, rendering.refusal(err, cmp.Or(outcome.Hint, rendering.FallbackHint))
}

func (r *Rendering) outcome(err error) rolestack.Outcome {
	outcome, found := outcomeOf(slices.Concat(Rules(r.InboxPrefixEnv), r.Rules), r.Stage, err)
	if !found {
		return rolestack.Outcome{
			Code: rolestack.ExitFailure,
		}
	}
	return outcome
}

func (r *Rendering) logs(outcome *rolestack.Outcome) bool {
	return r.Logger != nil && outcome.Event != ""
}

func (r *Rendering) refusal(err error, hint string) error {
	if hint == "" {
		return fmt.Errorf("%s%w", r.Prefix, err)
	}
	return fmt.Errorf("%s%w%s%s", r.Prefix, err, r.HintBreak, hint)
}
