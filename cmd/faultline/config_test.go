package main

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/netaddr"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

func environment(values map[string]string) lookupFunc {
	return func(name string) (string, bool) {
		value, found := values[name]
		return value, found
	}
}

type loadedVariables struct {
	Shared       Config
	Graph        graphConfig
	FeedMaxBytes int64
}

func loadVariables(t *testing.T, values map[string]string) (loadedVariables, error) {
	t.Helper()
	lookup := environment(values)
	shared, sharedErr := Load(lookup)
	graph, graphErr := loadGraph(lookup)
	partition, partitionErr := loadPartition(lookup)
	return loadedVariables{
		Shared:       shared,
		Graph:        graph,
		FeedMaxBytes: partition.FeedMaxBytes,
	}, errors.Join(sharedErr, graphErr, partitionErr)
}

func defaultConfig() Config {
	return Config{
		OTLPAddr: netaddr.ListenAddress{
			Host: "127.0.0.1",
			Port: "4317",
		},
		OTLPHTTPAddr: netaddr.ListenAddress{
			Host: "127.0.0.1",
			Port: "4318",
		},
		APIAddr: netaddr.ListenAddress{
			Host: "127.0.0.1",
			Port: "8080",
		},
		LogLevel: slog.LevelInfo,
	}
}

func defaultGraph() graphConfig {
	return graphConfig{
		Topology: topology.Limits{
			PairingTTL:    10 * time.Second,
			MaxPending:    100_000,
			TombstoneTTL:  time.Minute,
			MaxTombstones: 1_000_000,
			MaxNodes:      10_000,
			MaxEdges:      50_000,
			Windows: stream.Config{
				Size:            10 * time.Second,
				Delay:           30 * time.Second,
				AllowedLateness: 30 * time.Second,
				SlackWindows:    2,
			},
			EarlyFirePeriod:         time.Second,
			MaxSeries:               100_000,
			MaxOperationsPerService: 500,
			SketchEntries:           8 << 20,
		},
		APIResponseBudget: 256 << 20,
		IdleAfter:         35 * time.Second,
	}
}

func defaultVariables(edits ...func(loaded *loadedVariables)) loadedVariables {
	loaded := loadedVariables{
		Shared:       defaultConfig(),
		Graph:        defaultGraph(),
		FeedMaxBytes: 64 << 20,
	}
	for _, edit := range edits {
		edit(&loaded)
	}
	return loaded
}

func TestLoadReadsEveryVariable(t *testing.T) {
	tests := []struct {
		Name string
		Args map[string]string
		Want loadedVariables
	}{
		{
			Name: "empty environment gives the documented defaults",
			Args: map[string]string{},
			Want: defaultVariables(),
		},
		{
			Name: "unrelated variables are ignored",
			Args: map[string]string{
				"UNKNOWN": "x",
			},
			Want: defaultVariables(),
		},
		{
			Name: "every variable lands in its field",
			Args: map[string]string{
				envOTLPAddr:          "0.0.0.0:4317",
				envOTLPHTTPAddr:      "0.0.0.0:4319",
				envAPIAddr:           "[::1]:8081",
				envFeedMaxBytes:      "128MiB",
				envIdleAdvanceAfter:  "1m",
				envPairingTTL:        "20s",
				envPairingMaxPending: "500",
				envTombstoneTTL:      "2m",
				envTombstoneMax:      "600",
				envGraphMaxNodes:     "20000",
				envGraphMaxEdges:     "1",
				envLogLevel:          "debug",
				envSelfTracing:       "collector:4317",
				envAPIResponseBudget: "320MiB",
				envWindowSize:        "30s",
				envWatermarkDelay:    "0s",
				envAllowedLateness:   "2m",
				envSlackWindows:      "4",
				envEarlyFirePeriod:   "500ms",
				envMaxSeries:         "200000",
				envOperationsEach:    "999",
				envSketchEntries:     "16777216",
				envRouteRulesFile:    "/etc/faultline/routes.yaml",
			},
			Want: loadedVariables{
				Shared: Config{
					OTLPAddr: netaddr.ListenAddress{
						Host: "0.0.0.0",
						Port: "4317",
					},
					OTLPHTTPAddr: netaddr.ListenAddress{
						Host: "0.0.0.0",
						Port: "4319",
					},
					APIAddr: netaddr.ListenAddress{
						Host: "::1",
						Port: "8081",
					},
					RouteRulesFile:      "/etc/faultline/routes.yaml",
					LogLevel:            slog.LevelDebug,
					SelfTracingEndpoint: "collector:4317",
				},
				Graph: graphConfig{
					Topology: topology.Limits{
						PairingTTL:    20 * time.Second,
						MaxPending:    500,
						TombstoneTTL:  2 * time.Minute,
						MaxTombstones: 600,
						MaxNodes:      20_000,
						MaxEdges:      1,
						Windows: stream.Config{
							Size:            30 * time.Second,
							Delay:           0,
							AllowedLateness: 2 * time.Minute,
							SlackWindows:    4,
						},
						EarlyFirePeriod:         500 * time.Millisecond,
						MaxSeries:               200_000,
						MaxOperationsPerService: 999,
						SketchEntries:           16 << 20,
					},
					APIResponseBudget: 320 << 20,
					IdleAfter:         time.Minute,
				},
				FeedMaxBytes: 128 << 20,
			},
		},
		{
			Name: "an empty OTLP/HTTP address switches the port off",
			Args: map[string]string{
				envOTLPHTTPAddr: "",
			},
			Want: defaultVariables(func(loaded *loadedVariables) {
				loaded.Shared.OTLPHTTPAddr = netaddr.ListenAddress{}
			}),
		},
		{
			Name: "empty self-tracing endpoint means disabled",
			Args: map[string]string{
				envSelfTracing: "",
			},
			Want: defaultVariables(),
		},
		{
			Name: "size at the upper range edge in MiB",
			Args: map[string]string{
				envFeedMaxBytes: "512MiB",
			},
			Want: defaultVariables(func(loaded *loadedVariables) {
				loaded.FeedMaxBytes = 512 << 20
			}),
		},
		{
			Name: "size at the lower range edge in plain bytes",
			Args: map[string]string{
				envFeedMaxBytes: "50331648B",
			},
			Want: defaultVariables(func(loaded *loadedVariables) {
				loaded.FeedMaxBytes = 48 << 20
			}),
		},
		{
			Name: "size in KiB and GiB",
			Args: map[string]string{
				envFeedMaxBytes: "131072KiB",
			},
			Want: defaultVariables(func(loaded *loadedVariables) {
				loaded.FeedMaxBytes = 128 << 20
			}),
		},
		{
			Name: "tombstone ttl equal to pairing ttl is allowed",
			Args: map[string]string{
				envPairingTTL:   "30s",
				envTombstoneTTL: "30s",
			},
			Want: defaultVariables(func(loaded *loadedVariables) {
				loaded.Graph.Topology.PairingTTL = 30 * time.Second
				loaded.Graph.Topology.TombstoneTTL = 30 * time.Second
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			got, err := loadVariables(t, tt.Args)
			if err != nil {
				t.Fatalf("loadVariables: %v", err)
			}
			if diff := cmp.Diff(tt.Want, got); diff != "" {
				t.Errorf("config (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoadRejectsWithAnExactMessage(t *testing.T) {
	tests := []struct {
		Name    string
		Args    map[string]string
		Want    string
		WantErr error
	}{
		{
			Name: "duration without unit",
			Args: map[string]string{
				envPairingTTL: "10",
			},
			Want:    `PAIRING_TTL: invalid duration "10", want e.g. 10s`,
			WantErr: errInvalid,
		},
		{
			Name: "a negative duration reaches its owner",
			Args: map[string]string{
				envPairingTTL: "-10s",
			},
			Want:    "PAIRING_TTL: -10s must be positive",
			WantErr: fielderr.ErrNotPositive,
		},
		{
			Name: "duration with a space",
			Args: map[string]string{
				envPairingTTL: " 10s",
			},
			Want:    `PAIRING_TTL: invalid duration " 10s", want e.g. 10s`,
			WantErr: errInvalid,
		},
		{
			Name: "duration in the wrong case",
			Args: map[string]string{
				envPairingTTL: "10S",
			},
			Want:    `PAIRING_TTL: invalid duration "10S", want e.g. 10s`,
			WantErr: errInvalid,
		},
		{
			Name: "count above range",
			Args: map[string]string{
				envGraphMaxNodes: "30000",
			},
			Want:    "GRAPH_MAX_NODES: 30000 must not be above 20000",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "count of zero",
			Args: map[string]string{
				envGraphMaxEdges: "0",
			},
			Want:    "GRAPH_MAX_EDGES: 0 must be positive",
			WantErr: fielderr.ErrNotPositive,
		},
		{
			Name: "count with a sign",
			Args: map[string]string{
				envTombstoneMax: "+5",
			},
			Want:    `TOMBSTONE_MAX: invalid integer "+5" (not an unsigned decimal integer), want e.g. 1000000`,
			WantErr: errInvalid,
		},
		{
			Name: "count overflowing int64",
			Args: map[string]string{
				envTombstoneMax: "99999999999999999999",
			},
			Want: `TOMBSTONE_MAX: invalid integer "99999999999999999999" (value overflows int64: ` +
				`strconv.ParseUint: parsing "99999999999999999999": value out of range), want e.g. 1000000`,
			WantErr: size.ErrOverflow,
		},
		{
			Name: "size without unit",
			Args: map[string]string{
				envFeedMaxBytes: "64",
			},
			Want:    `FEED_MAX_BYTES: invalid size "64" (unknown size unit), want e.g. 64MiB`,
			WantErr: size.ErrUnknownUnit,
		},
		{
			Name: "size in the wrong case",
			Args: map[string]string{
				envFeedMaxBytes: "64mib",
			},
			Want:    `FEED_MAX_BYTES: invalid size "64mib" (unknown size unit), want e.g. 64MiB`,
			WantErr: size.ErrUnknownUnit,
		},
		{
			Name: "size above range",
			Args: map[string]string{
				envFeedMaxBytes: "1GiB",
			},
			Want:    "FEED_MAX_BYTES: 1GiB must not be above 512MiB",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "size overflowing before multiplication",
			Args: map[string]string{
				envFeedMaxBytes: "9999999999GiB",
			},
			Want:    `FEED_MAX_BYTES: invalid size "9999999999GiB" (value overflows int64), want e.g. 64MiB`,
			WantErr: size.ErrOverflow,
		},
		{
			Name: "empty value is a typo, not the default",
			Args: map[string]string{
				envGraphMaxNodes: "",
			},
			Want:    "GRAPH_MAX_NODES: empty value, unset the variable to use the default",
			WantErr: errEmpty,
		},
		{
			Name: "address without host",
			Args: map[string]string{
				envOTLPAddr: ":4317",
			},
			Want:    `OTLP_GRPC_ADDR: invalid address ":4317" (host is empty), want host:port`,
			WantErr: netaddr.ErrEmptyHost,
		},
		{
			Name: "listen address without host",
			Args: map[string]string{
				envAPIAddr: ":0",
			},
			Want:    `API_ADDR: invalid address ":0" (host is empty), want host:port`,
			WantErr: netaddr.ErrEmptyHost,
		},
		{
			Name: "listen address with port out of range",
			Args: map[string]string{
				envAPIAddr: "127.0.0.1:65536",
			},
			Want:    `API_ADDR: invalid address "127.0.0.1:65536" (listen port must be 0 … 65535), want host:port`,
			WantErr: netaddr.ErrListenPort,
		},
		{
			Name: "endpoint with port zero",
			Args: map[string]string{
				envSelfTracing: "127.0.0.1:0",
			},
			Want: `SELF_TRACING_ENDPOINT: invalid address "127.0.0.1:0" ` +
				"(port must be 1 … 65535), want host:port",
			WantErr: netaddr.ErrPort,
		},
		{
			Name: "address with a leading space",
			Args: map[string]string{
				envOTLPAddr: " 127.0.0.1:4317",
			},
			Want:    `OTLP_GRPC_ADDR: invalid address " 127.0.0.1:4317" (contains whitespace), want host:port`,
			WantErr: netaddr.ErrWhitespace,
		},
		{
			Name: "address without port",
			Args: map[string]string{
				envAPIAddr: "localhost",
			},
			Want: `API_ADDR: invalid address "localhost" ` +
				"(address localhost: missing port in address), want host:port",
			WantErr: errAddress,
		},
		{
			Name: "endpoint with port out of range",
			Args: map[string]string{
				envSelfTracing: "collector:70000",
			},
			Want: `SELF_TRACING_ENDPOINT: invalid address "collector:70000" ` +
				"(port must be 1 … 65535), want host:port",
			WantErr: netaddr.ErrPort,
		},
		{
			Name: "unknown log level",
			Args: map[string]string{
				envLogLevel: "Info",
			},
			Want:    `LOG_LEVEL: unknown log level "Info", want debug, info, warn or error`,
			WantErr: errUnknownLevel,
		},
		{
			Name: "tombstone ttl below pairing ttl",
			Args: map[string]string{
				envPairingTTL:   "30s",
				envTombstoneTTL: "20s",
			},
			Want:    "TOMBSTONE_TTL: 20s must not be below PAIRING_TTL (30s)",
			WantErr: fielderr.ErrBelow,
		},
		{
			Name: "window above five minutes",
			Args: map[string]string{
				envWindowSize: "10m",
			},
			Want:    "WINDOW_SIZE: 10m0s must not be above 5m0s",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "allowed lateness above ten minutes",
			Args: map[string]string{
				envAllowedLateness: "11m",
			},
			Want:    "ALLOWED_LATENESS: 11m0s must not be above 10m0s",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "slack windows above sixteen",
			Args: map[string]string{
				envSlackWindows: "17",
			},
			Want:    "HORIZON_SLACK_WINDOWS: 17 must not be above 16",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "early fire period above the window",
			Args: map[string]string{
				envEarlyFirePeriod: "15s",
			},
			Want:    "EARLY_FIRE_PERIOD: 15s must not be above WINDOW_SIZE (10s)",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "idle pulse sooner than the early fire period",
			Args: map[string]string{
				envEarlyFirePeriod:  "2s",
				envIdleAdvanceAfter: "1s",
			},
			Want:    "IDLE_ADVANCE_AFTER: 1s must not be below EARLY_FIRE_PERIOD (2s)",
			WantErr: fielderr.ErrBelow,
		},
		{
			Name: "operations per service above 999",
			Args: map[string]string{
				envOperationsEach: "1000",
			},
			Want:    "MAX_OPERATIONS_PER_SERVICE: 1000 must not be above 999",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "series above a million",
			Args: map[string]string{
				envMaxSeries: "1000001",
			},
			Want:    "MAX_SERIES: 1000001 must not be above 1000000",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "sketch arena below one Mi entries",
			Args: map[string]string{
				envSketchEntries: "1024",
			},
			Want:    "SKETCH_MAX_ENTRIES: 1024 must not be below one full sketch of 2048",
			WantErr: fielderr.ErrBelow,
		},
		{
			Name: "pending halves above a million",
			Args: map[string]string{
				envPairingMaxPending: "1000001",
			},
			Want:    "PAIRING_MAX_PENDING: 1000001 must not be above 1000000",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "tombstones above five million",
			Args: map[string]string{
				envTombstoneMax: "5000001",
			},
			Want:    "TOMBSTONE_MAX: 5000001 must not be above 5000000",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "watermark delay above five minutes",
			Args: map[string]string{
				envWatermarkDelay: "6m",
			},
			Want:    "WATERMARK_DELAY: 6m0s must not be above 5m0s",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "checkpoint interval above a minute",
			Args: map[string]string{
				envCheckpointInterval: "2m",
			},
			Want:    "CHECKPOINT_INTERVAL: 2m0s must not be above 1m0s",
			WantErr: fielderr.ErrAbove,
		},
		{
			Name: "empty route rules path",
			Args: map[string]string{
				envRouteRulesFile: "",
			},
			Want:    "ROUTE_RULES_FILE: empty value, unset the variable to use the default",
			WantErr: errEmpty,
		},
		{
			Name: "response budget above 1 GiB",
			Args: map[string]string{
				envAPIResponseBudget: "2GiB",
			},
			Want:    "API_RESPONSE_BUDGET: 2GiB must not be above 1GiB",
			WantErr: fielderr.ErrAbove,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			err := builtRole(processorEnvironment(t, tt.Args), processorRole())
			if !errors.Is(err, tt.WantErr) {
				t.Fatalf("the processor role refused with %v, want %v", err, tt.WantErr)
			}
			if diff := cmp.Diff(tt.Want, err.Error()); diff != "" {
				t.Errorf("message (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoadReportsEveryErrorAtOnce(t *testing.T) {
	_, err := loadVariables(t, map[string]string{
		envPairingTTL:    "10",
		envGraphMaxNodes: "30000",
		envFeedMaxBytes:  "64",
	})
	want := []string{
		`PAIRING_TTL: invalid duration "10", want e.g. 10s`,
		"GRAPH_MAX_NODES: 30000 must not be above 20000",
		`FEED_MAX_BYTES: invalid size "64" (unknown size unit), want e.g. 64MiB`,
	}
	if err == nil {
		t.Fatal("Load accepted three invalid variables")
	}
	if diff := cmp.Diff(want, strings.Split(err.Error(), "\n")); diff != "" {
		t.Errorf("messages (-want +got):\n%s", diff)
	}
}

func TestTheProcessorReportsEveryRuleThatFailsInLoadAndBuildAtOnce(t *testing.T) {
	err := builtRole(processorEnvironment(t, map[string]string{
		envPairingTTL:        "30s",
		envTombstoneTTL:      "20s",
		envWindowSize:        "7s",
		envWatermarkDelay:    "-1s",
		envSketchEntries:     "3000000",
		envIdleAdvanceAfter:  "500ms",
		envAPIResponseBudget: "128MiB",
		envSelfTracing:       otlp.DefaultAddress,
	}), processorRole())
	want := []string{
		"TOMBSTONE_TTL: 20s must not be below PAIRING_TTL (30s)",
		"WINDOW_SIZE: 7s must divide 1h0m0s without a remainder",
		"WATERMARK_DELAY: -1s must not be below 0s",
		"SKETCH_MAX_ENTRIES: 3000000 must be a power of two",
		`SELF_TRACING_ENDPOINT: "127.0.0.1:4317" must differ from OTLP_GRPC_ADDR`,
		"IDLE_ADVANCE_AFTER: 500ms must not be below EARLY_FIRE_PERIOD (1s)",
		"API_RESPONSE_BUDGET: 134217728 must not be below the worst response at the graph limits (258002560)",
	}
	if err == nil {
		t.Fatal("the processor accepted seven broken rules")
	}
	if diff := cmp.Diff(want, strings.Split(err.Error(), "\n")); diff != "" {
		t.Errorf("messages (-want +got):\n%s", diff)
	}
}

func TestLoadAcceptsAnIdlePulseEqualToTheEarlyFirePeriod(t *testing.T) {
	graph, err := loadGraph(environment(map[string]string{
		envEarlyFirePeriod:  "2s",
		envIdleAdvanceAfter: "2s",
	}))
	if err != nil {
		t.Fatalf("loadGraph = %v, want an idle pulse equal to the early fire period accepted", err)
	}
	if diff := cmp.Diff(2*time.Second, graph.IdleAfter); diff != "" {
		t.Errorf("idle after (-want +got):\n%s", diff)
	}
}

func TestCrossCheckIsSkippedWhenAnInputFailed(t *testing.T) {
	_, err := loadGraph(environment(map[string]string{
		envPairingTTL:   "1h",
		envTombstoneTTL: "5s",
	}))
	if errors.Is(err, fielderr.ErrBelow) {
		t.Errorf("cross-check reported against an unparsed pairing ttl: %v", err)
	}
	if !errors.Is(err, fielderr.ErrAbove) {
		t.Errorf("Load = %v, want only the pairing ttl range error", err)
	}
}

func TestEveryRoleRefusesABrokenAddressWithOneLineEach(t *testing.T) {
	for _, command := range []string{commandIngester, commandProcessor, commandAll} {
		t.Run(command, func(t *testing.T) {
			values := processorEnvironment(t, map[string]string{
				envOTLPAddr:     ":4317",
				envOTLPHTTPAddr: ":4318",
				envAPIAddr:      "127.0.0.1:65536",
				envSelfTracing:  "127.0.0.1:0",
			})
			assertRefusedWithTheLines(t, command, values, []string{
				`OTLP_GRPC_ADDR: invalid address ":4317" (host is empty), want host:port`,
				`OTLP_HTTP_ADDR: invalid address ":4318" (host is empty), want host:port`,
				`API_ADDR: invalid address "127.0.0.1:65536" (listen port must be 0 … 65535), want host:port`,
				`SELF_TRACING_ENDPOINT: invalid address "127.0.0.1:0" (port must be 1 … 65535), want host:port`,
			})
		})
	}
}

func TestASelfTracingEndpointAtTheIngestAddressRefusesToStartNamingBothVariables(t *testing.T) {
	for _, command := range []string{commandIngester, commandProcessor, commandAll} {
		t.Run(command, func(t *testing.T) {
			values := processorEnvironment(t, map[string]string{
				envSelfTracing: otlp.DefaultAddress,
			})
			want := `SELF_TRACING_ENDPOINT: "127.0.0.1:4317" must differ from OTLP_GRPC_ADDR`
			assertRefusedWithTheLine(t, command, values, want)
		})
	}
}

func TestTwoListenersOnOnePortRefuseToStartNamingBothVariables(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "the API on the gRPC port",
			args: map[string]string{
				envAPIAddr: "0.0.0.0:4317",
			},
			want: `API_ADDR: "0.0.0.0:4317" shares port 4317 and must differ from OTLP_GRPC_ADDR ("127.0.0.1:4317")`,
		},
		{
			name: "the API on the HTTP port",
			args: map[string]string{
				envAPIAddr: "0.0.0.0:4318",
			},
			want: `API_ADDR: "0.0.0.0:4318" shares port 4318 and must differ from OTLP_HTTP_ADDR ("127.0.0.1:4318")`,
		},
		{
			name: "both ports of OTLP on one address",
			args: map[string]string{
				envOTLPHTTPAddr: "127.0.0.1:4317",
			},
			want: `OTLP_HTTP_ADDR: "127.0.0.1:4317" shares port 4317 and must differ from OTLP_GRPC_ADDR ("127.0.0.1:4317")`,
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
