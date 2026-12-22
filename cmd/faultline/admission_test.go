package main

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func testIngest() ingestConfig {
	return ingestConfig{
		RequestsPerSecond:  2000,
		MaxConnections:     64,
		HTTPMaxConnections: 64,
	}
}

func TestTheIngestLimitsComeFromTheEnvironment(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    ingestConfig
		wantErr error
	}{
		{
			name: "the default",
			args: map[string]string{},
			want: ingestConfig{
				RequestsPerSecond:  2000,
				MaxConnections:     64,
				HTTPMaxConnections: 64,
			},
		},
		{
			name: "a request rate",
			args: map[string]string{
				envIngestRequestRate: "300",
			},
			want: ingestConfig{
				RequestsPerSecond:  300,
				MaxConnections:     64,
				HTTPMaxConnections: 64,
			},
		},
		{
			name: "a connection limit",
			args: map[string]string{
				envOTLPConnections: "16",
			},
			want: ingestConfig{
				RequestsPerSecond:  2000,
				MaxConnections:     16,
				HTTPMaxConnections: 64,
			},
		},
		{
			name: "a connection limit of the HTTP port",
			args: map[string]string{
				envHTTPConnections: "16",
			},
			want: ingestConfig{
				RequestsPerSecond:  2000,
				MaxConnections:     64,
				HTTPMaxConnections: 16,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadIngest(environment(tt.args))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "ingest", tt.want, got)
		})
	}
}

func TestEveryIngestRoleReadsTheRequestRate(t *testing.T) {
	values := processorEnvironment(t, map[string]string{
		envIngestRequestRate: "300",
	})
	ingester, ingesterErr := loadIngester(processOf(values), clock.System{})
	all, allErr := loadAll(processOf(values), clock.System{})
	if err := errors.Join(ingesterErr, allErr); err != nil {
		t.Fatalf("load: %v", err)
	}
	want := []int{300, 300}
	difftest.Assert(t, "requests per second", want, []int{ingester.Ingest.RequestsPerSecond, all.Ingest.RequestsPerSecond})
}

func TestAnIngestLimitOutsideItsRangeRefusesToStartNamingItsVariable(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "a request rate",
			args: map[string]string{
				envIngestRequestRate: "0",
			},
			want: "INGEST_MAX_REQUESTS_PER_SEC: 0 must not be below 1",
		},
		{
			name: "a connection limit",
			args: map[string]string{
				envOTLPConnections: "1025",
			},
			want: "OTLP_GRPC_MAX_CONNECTIONS: 1025 must not be above 1024",
		},
		{
			name: "a connection limit of the HTTP port",
			args: map[string]string{
				envHTTPConnections: "1025",
			},
			want: "OTLP_HTTP_MAX_CONNECTIONS: 1025 must not be above 1024",
		},
	}
	for _, tt := range tests {
		for _, command := range []string{commandIngester, commandAll} {
			t.Run(tt.name+"/"+command, func(t *testing.T) {
				assertRefusedWithTheLine(t, command, processorEnvironment(t, tt.args), tt.want)
			})
		}
	}
}
