package main

import (
	"errors"
	"fmt"
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/ownership"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
)

const (
	eventSignalStop     = "signal.stop"
	eventIngestGraceful = "otlp.graceful_stop"
	eventIngestStop     = "otlp.stop"
	eventJournalClose   = "journal.close"
	eventPipelineExit   = "pipeline.exit"
	eventStatsExit      = "stats.exit"
	outcomeHintKey      = "hint"
)

func outcomeOf(seen *rolestack.Observed) rolestack.Outcome {
	return rolestack.Classify(slices.Concat(natsexit.Rules(), restoreRules()), seen)
}

func outcomeLine(outcome *rolestack.Outcome) map[string]any {
	line := map[string]any{}
	for _, attr := range outcome.Attrs {
		line[attr.Key] = attr.Value.String()
	}
	if outcome.Hint != "" {
		line[outcomeHintKey] = outcome.Hint
	}
	return line
}

var (
	errA         = errors.New("a failed")
	errLeaseGone = fmt.Errorf("renew: %w", ownership.ErrLeaseLost)
)
