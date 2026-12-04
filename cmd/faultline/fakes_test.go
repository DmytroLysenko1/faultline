package main

import (
	"slices"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsexit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
)

func outcomeOf(seen *rolestack.Observed) rolestack.Outcome {
	return rolestack.Classify(slices.Concat(natsexit.Rules(), partition.Rules()), seen)
}
