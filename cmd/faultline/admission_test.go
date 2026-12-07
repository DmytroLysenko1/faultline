package main

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
)

func testIngest() ingestConfig {
	return ingestConfig{
		RequestsPerSecond: 2000,
		MaxConnections:    64,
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
				RequestsPerSecond: 2000,
				MaxConnections:    64,
			},
		},
		{
			name: "the lowest",
			args: map[string]string{
				envIngestRequestRate: "1",
			},
			want: ingestConfig{
				RequestsPerSecond: 1,
				MaxConnections:    64,
			},
		},
		{
			name: "the highest",
			args: map[string]string{
				envIngestRequestRate: "100000",
			},
			want: ingestConfig{
				RequestsPerSecond: 100_000,
				MaxConnections:    64,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadIngest(environment(tt.args), defaultOTLPAddr)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if err == nil {
				difftest.Assert(t, "ingest", tt.want, got)
			}
		})
	}
}

func TestAnIngestLimitOutsideItsBoundsNamesItsVariable(t *testing.T) {
	tests := []struct {
		name    string
		args    map[string]string
		want    string
		wantErr error
	}{
		{
			name: "a request rate of zero",
			args: map[string]string{
				envIngestRequestRate: "0",
			},
			want:    "INGEST_MAX_REQUESTS_PER_SEC: 0 must not be below 1",
			wantErr: fielderr.ErrBelow,
		},
		{
			name: "a connection limit above the highest",
			args: map[string]string{
				envOTLPConnections: "1025",
			},
			want:    "OTLP_GRPC_MAX_CONNECTIONS: 1025 must not be above 1024",
			wantErr: fielderr.ErrAbove,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadIngest(environment(tt.args), defaultOTLPAddr)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			difftest.Assert(t, "refusal", tt.want, err.Error())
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

func TestARequestRateOutOfRangeRefusesToStartWithCodeTwo(t *testing.T) {
	for _, command := range []string{commandIngester, commandAll} {
		t.Run(command, func(t *testing.T) {
			var stderr bytes.Buffer
			code := realMain(&process{
				Args: []string{command},
				Lookup: environment(processorEnvironment(t, map[string]string{
					envIngestRequestRate: "100001",
					envMemoryLimit:       "1MiB",
				})),
				ReadCgroup:     membudgettest.NoCgroup,
				SetMemoryLimit: (&recordedLimit{}).setLimit,
				Stderr:         &stderr,
				Hostname:       podHostname,
			})
			difftest.Assert(t, "code", exitConfig, code)
			if !strings.Contains(stderr.String(), envIngestRequestRate) {
				t.Errorf("stderr = %q, want it to name %s", stderr.String(), envIngestRequestRate)
			}
		})
	}
}
