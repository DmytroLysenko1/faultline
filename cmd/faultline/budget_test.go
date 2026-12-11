package main

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const manifestMemoryLimit = 1632 << 20

func allContributions(t *testing.T, values map[string]string) []membudget.Contribution {
	t.Helper()
	setup, err := loadAll(processOf(processorEnvironment(t, values)), clock.System{})
	if err != nil {
		t.Fatalf("loadAll: %v", err)
	}
	logger := logtest.Logger(&logtest.Buffer{})
	return stackOf(t)(allStack(&setup, rolestack.NewLifecycle(logger), logger)).Contributions()
}

func TestBudgetAtTheMemoryLimit(t *testing.T) {
	type args struct {
		values map[string]string
		limit  func(worst int64) int64
	}
	manifest := func(int64) int64 {
		return manifestMemoryLimit
	}
	tests := []struct {
		Name    string
		Args    args
		WantErr error
	}{
		{
			Name: "defaults fit the manifest limit",
			Args: args{
				values: map[string]string{},
				limit:  manifest,
			},
		},
		{
			Name: "defaults do not fit a limit one MiB below what they need",
			Args: args{
				values: map[string]string{},
				limit: func(worst int64) int64 {
					return worst/membudget.SharePercent*percent - size.MiB
				},
			},
			WantErr: membudget.ErrOverBudget,
		},
		{
			Name: "every variable in range but the sum over the limit",
			Args: args{
				values: map[string]string{
					envFeedMaxBytes:      "512MiB",
					envTombstoneMax:      "5000000",
					envPairingMaxPending: "1000000",
				},
				limit: manifest,
			},
			WantErr: membudget.ErrOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			parts := allContributions(t, tt.Args.values)
			if err := membudget.Check(parts, tt.Args.limit(membudget.Total(parts))); !errors.Is(err, tt.WantErr) {
				t.Errorf("checkParts = %v, want %v", err, tt.WantErr)
			}
		})
	}
}

func TestLargestAllowedGraphResponseFitsTheSendLimit(t *testing.T) {
	if got := graphservice.ResponseBytes(traffic.MaxServedNodes, traffic.MaxServedEdges); got > connectapi.SendMaxBytes {
		t.Errorf(
			"worst response at the range limits = %s, SendMaxBytes %s",
			membudget.InMiB(got),
			membudget.InMiB(connectapi.SendMaxBytes),
		)
	}
}
