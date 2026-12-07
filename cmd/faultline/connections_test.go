package main

import (
	"errors"
	"testing"

	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlpunit"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

func TestEachIngestRoleHasItsConnectionLimit(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want []int
	}{
		{
			name: "the defaults: 64 for the ingester, 4 for all",
			args: map[string]string{},
			want: []int{64, 4},
		},
		{
			name: "the environment wins over the default of all",
			args: map[string]string{
				envOTLPConnections: "16",
			},
			want: []int{16, 16},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := processorEnvironment(t, tt.args)
			ingester, ingesterErr := loadIngester(processOf(values), clock.System{})
			all, allErr := loadAll(processOf(values), clock.System{})
			if err := errors.Join(ingesterErr, allErr); err != nil {
				t.Fatalf("load: %v", err)
			}
			got := []int{ingester.Ingest.MaxConnections, all.Ingest.MaxConnections}
			difftest.Assert(t, "max connections of the ingester and all", tt.want, got)
		})
	}
}

func TestAnOverBudgetConnectionLimitRefusesToStart(t *testing.T) {
	contributions := allContributions(t, map[string]string{
		envOTLPConnections: "64",
	})
	err := membudget.Check(contributions, defaultMemoryLimit)
	if !errors.Is(err, membudget.ErrOverBudget) {
		t.Fatalf("all with 64 connections = %v, want %v", err, membudget.ErrOverBudget)
	}
	connections := lo.Filter(contributions, func(contribution membudget.Contribution, _ int) bool {
		return contribution.Name == otlpunit.ContributionConnections
	})
	want := []membudget.Contribution{
		{
			Name:  otlpunit.ContributionConnections,
			Bytes: otlp.ConnectionsHeapBytes(64),
		},
	}
	difftest.Assert(t, "the otlp connections contribution", want, connections)
}
