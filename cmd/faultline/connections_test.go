package main

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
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
