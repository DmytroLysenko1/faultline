package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
)

const connectionsName = "OTLP_GRPC_MAX_CONNECTIONS"

func TestTheConnectionLimitComesFromTheEnvironment(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    int
		wantErr error
	}{
		{
			name: "the default",
			args: map[string]string{},
			want: 64,
		},
		{
			name: "the lowest",
			args: map[string]string{
				connectionsName: "1",
			},
			want: 1,
		},
		{
			name: "the highest",
			args: map[string]string{
				connectionsName: "1024",
			},
			want: 1024,
		},
		{
			name: "zero",
			args: map[string]string{
				connectionsName: "0",
			},
			wantErr: errOutOfRange,
		},
		{
			name: "above the highest",
			args: map[string]string{
				connectionsName: "1025",
			},
			wantErr: errOutOfRange,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadIngest(environment(tt.args), defaultOTLPAddr)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if err == nil {
				difftest.Assert(t, "max connections", tt.want, got.MaxConnections)
			}
		})
	}
}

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
				connectionsName: "16",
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
	err := membudget.Check(allContributions(t, map[string]string{
		connectionsName: "64",
	}), defaultMemoryLimit)
	if !errors.Is(err, membudget.ErrOverBudget) {
		t.Fatalf("all with 64 connections = %v, want %v", err, membudget.ErrOverBudget)
	}
	if !strings.Contains(err.Error(), "otlp connections 145.0 MiB") {
		t.Errorf("the refusal %q does not name the otlp connections", err)
	}
}
