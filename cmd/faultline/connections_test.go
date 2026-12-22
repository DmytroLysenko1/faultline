package main

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

type connectionLimits struct {
	GRPC int
	HTTP int
}

func connectionLimitsOf(cfg ingestConfig) connectionLimits {
	return connectionLimits{
		GRPC: cfg.MaxConnections,
		HTTP: cfg.HTTPMaxConnections,
	}
}

func TestEachIngestRoleHasItsConnectionLimit(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want []connectionLimits
	}{
		{
			name: "the defaults: 64 for the ingester, 4 for all",
			args: map[string]string{},
			want: []connectionLimits{
				{
					GRPC: 64,
					HTTP: 64,
				},
				{
					GRPC: 4,
					HTTP: 4,
				},
			},
		},
		{
			name: "the environment wins over the default of all",
			args: map[string]string{
				envOTLPConnections: "16",
			},
			want: []connectionLimits{
				{
					GRPC: 16,
					HTTP: 64,
				},
				{
					GRPC: 16,
					HTTP: 4,
				},
			},
		},
		{
			name: "the HTTP port has a variable of its own",
			args: map[string]string{
				envHTTPConnections: "16",
			},
			want: []connectionLimits{
				{
					GRPC: 64,
					HTTP: 16,
				},
				{
					GRPC: 4,
					HTTP: 16,
				},
			},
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
			got := []connectionLimits{connectionLimitsOf(ingester.Ingest), connectionLimitsOf(all.Ingest)}
			difftest.Assert(t, "max connections of the ingester and all", tt.want, got)
		})
	}
}
