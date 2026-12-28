package main

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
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

func TestAnOverBudgetRefusalNamesTheSettingAndTheValueThatFits(t *testing.T) {
	tests := []struct {
		name    string
		command string
		args    map[string]string
		want    string
	}{
		{
			name:    "all with one HTTP connection too many",
			command: commandAll,
			args: map[string]string{
				envHTTPConnections: "52",
			},
			want: "worst-case memory exceeds the budget: 1387.8 MiB > 85% of GOMEMLIMIT 1632.0 MiB, " +
				"raise it to at least 1633MiB or reduce a part: otlp requests 440.0 MiB (fixed), " +
				"pairing, graph and traffic 403.9 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES, PAIRING_MAX_PENDING, TOMBSTONE_MAX, " +
				"MAX_SERIES, SKETCH_MAX_ENTRIES, WATERMARK_DELAY, ALLOWED_LATENESS, HORIZON_SLACK_WINDOWS or raise WINDOW_SIZE), " +
				"api responses 256.0 MiB (lower API_RESPONSE_BUDGET to 255MiB), " +
				"feed credit and pull 88.0 MiB (lower FEED_MAX_BYTES to 63MiB), records before pubAck 60.0 MiB (fixed), " +
				"otlp http connections 47.0 MiB (lower OTLP_HTTP_MAX_CONNECTIONS to 51), batch apply 27.8 MiB (fixed), " +
				"snapshots 23.9 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), " +
				"otlp connections 20.3 MiB (lower OTLP_GRPC_MAX_CONNECTIONS to 3), nats connections 16.1 MiB (fixed), " +
				"checkpoint 3.5 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), token directory 0.8 MiB (fixed), " +
				"admission tokens 0.4 MiB (fixed)",
		},
		{
			name:    "the ingester with one HTTP connection too many",
			command: commandIngester,
			args: map[string]string{
				envHTTPConnections: "810",
			},
			want: "worst-case memory exceeds the budget: 1387.3 MiB > 85% of GOMEMLIMIT 1632.0 MiB, " +
				"raise it to at least 1633MiB or reduce a part: " +
				"otlp http connections 732.5 MiB (lower OTLP_HTTP_MAX_CONNECTIONS to 809), otlp requests 440.0 MiB (fixed), " +
				"otlp connections 145.0 MiB (lower OTLP_GRPC_MAX_CONNECTIONS to 63), records before pubAck 60.0 MiB (fixed), " +
				"nats connections 8.5 MiB (fixed), token directory 0.8 MiB (fixed), admission tokens 0.4 MiB (fixed)",
		},
		{
			name:    "the processor that traces itself under half of its memory",
			command: commandProcessor,
			args: map[string]string{
				envMemoryLimit: "816MiB",
				envSelfTracing: "127.0.0.1:4317",
				envOTLPAddr:    "127.0.0.1:4327",
			},
			want: "worst-case memory exceeds the budget: 965.7 MiB > 85% of GOMEMLIMIT 816.0 MiB, " +
				"raise it to at least 1137MiB or reduce a part: " +
				"pairing, graph and traffic 553.4 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES, PAIRING_MAX_PENDING, TOMBSTONE_MAX, " +
				"MAX_SERIES, SKETCH_MAX_ENTRIES, WATERMARK_DELAY, ALLOWED_LATENESS, HORIZON_SLACK_WINDOWS or raise WINDOW_SIZE), " +
				"api responses 256.0 MiB (lower API_RESPONSE_BUDGET, not enough alone), " +
				"feed credit and pull 88.0 MiB (lower FEED_MAX_BYTES, not enough alone), batch apply 27.8 MiB (fixed), " +
				"snapshots 23.9 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), nats connections 11.1 MiB (fixed), " +
				"checkpoint 3.5 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), " +
				"self-tracing 2.0 MiB (unset SELF_TRACING_ENDPOINT)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRefusedWithTheLine(t, tt.command, processorEnvironment(t, tt.args), tt.want)
		})
	}
}

func TestTheAdvisedValueFitsAndTheNextOneDoesNot(t *testing.T) {
	tests := []struct {
		name    string
		setting string
		fits    string
		refused string
		others  map[string]string
	}{
		{
			name:    "HTTP connections",
			setting: envHTTPConnections,
			fits:    "51",
			refused: "52",
		},
		{
			name:    "gRPC connections",
			setting: envOTLPConnections,
			fits:    "24",
			refused: "25",
		},
		{
			name:    "the API response budget next to 52 HTTP connections",
			setting: envAPIResponseBudget,
			fits:    "255MiB",
			refused: "256MiB",
			others: map[string]string{
				envHTTPConnections: "52",
			},
		},
		{
			name:    "the feed credit next to 52 HTTP connections",
			setting: envFeedMaxBytes,
			fits:    "63MiB",
			refused: "64MiB",
			others: map[string]string{
				envHTTPConnections: "52",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			over := func(value string) bool {
				values := map[string]string{
					tt.setting: value,
				}
				maps.Copy(values, tt.others)
				return errors.Is(membudget.Check(allContributions(t, values), defaultMemoryLimit), membudget.ErrOverBudget)
			}
			difftest.Assert(t, "over the budget at the advised value and at the next one", []bool{false, true}, []bool{
				over(tt.fits),
				over(tt.refused),
			})
		})
	}
}

func TestTheAdvisedMemoryLimitIsTheSmallestThatFits(t *testing.T) {
	parts := ingesterContributions(t)
	difftest.Assert(t, "over the budget at 839 MiB and at 838 MiB", []bool{false, true}, []bool{
		errors.Is(membudget.Check(parts, 839*size.MiB), membudget.ErrOverBudget),
		errors.Is(membudget.Check(parts, 838*size.MiB), membudget.ErrOverBudget),
	})
	refusal := budgetRefusal(t, parts, 838*size.MiB)
	if !strings.Contains(refusal, "raise it to at least 839MiB") {
		t.Errorf("the refusal does not name 839 MiB: %s", refusal)
	}
}

func TestTheAdviceHoldsFarOverTheBudget(t *testing.T) {
	tests := []struct {
		name        string
		connections string
		want        string
	}{
		{
			name:        "the most HTTP connections come down to what fits",
			connections: "1024",
			want:        "(lower OTLP_HTTP_MAX_CONNECTIONS to 51)",
		},
		{
			name:        "a response budget that the next start refuses is not advised",
			connections: "70",
			want:        "api responses 256.0 MiB (lower API_RESPONSE_BUDGET, not enough alone)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parts := allContributions(t, map[string]string{
				envHTTPConnections: tt.connections,
			})
			if refusal := budgetRefusal(t, parts, defaultMemoryLimit); !strings.Contains(refusal, tt.want) {
				t.Errorf("the refusal does not hold %q: %s", tt.want, refusal)
			}
		})
	}
}

func namedSettings(part *membudget.Contribution) []string {
	var names []string
	for _, remedy := range part.Remedies {
		for _, field := range remedy.Fields {
			names = append(names, string(fieldEnv().rename(field)))
		}
	}
	slices.Sort(names)
	return names
}

func settingsThatShrink(t *testing.T, tuned map[string]string) map[string][]string {
	t.Helper()
	base := bytesByPart(allContributions(t, tracedByItself()))
	shrunk := map[string][]string{}
	for _, name := range slices.Sorted(maps.Keys(tuned)) {
		values := tracedByItself()
		values[name] = tuned[name]
		changed := bytesByPart(allContributions(t, values))
		for part, bytes := range base {
			if changed[part] < bytes {
				shrunk[part] = append(shrunk[part], name)
			}
		}
	}
	return shrunk
}

func tracedByItself() map[string]string {
	return map[string]string{
		envSelfTracing: "127.0.0.1:4999",
	}
}

func bytesByPart(parts []membudget.Contribution) map[string]int64 {
	sizes := map[string]int64{}
	for _, part := range parts {
		sizes[part.Name] = part.Bytes
	}
	return sizes
}

func TestEveryPartNamesExactlyTheSettingsThatShrinkIt(t *testing.T) {
	shrunk := settingsThatShrink(t, map[string]string{
		envPairingTTL:         "5s",
		envPairingMaxPending:  "50000",
		envTombstoneTTL:       "30s",
		envTombstoneMax:       "500000",
		envGraphMaxNodes:      "5000",
		envGraphMaxEdges:      "25000",
		envWindowSize:         "20s",
		envWatermarkDelay:     "10s",
		envAllowedLateness:    "10s",
		envSlackWindows:       "1",
		envEarlyFirePeriod:    "2s",
		envMaxSeries:          "50000",
		envOperationsEach:     "250",
		envSketchEntries:      "1048576",
		envIdleAdvanceAfter:   "40s",
		envFeedMaxBytes:       "48MiB",
		envCheckpointInterval: "20s",
		envAPIResponseBudget:  "250MiB",
		envOTLPConnections:    "3",
		envHTTPConnections:    "3",
		envIngestRequestRate:  "100",
		envSelfTracing:        "",
		envPublishTimeout:     "2s",
		envDuplicateWindow:    "10m",
	})
	named := map[string][]string{}
	for _, part := range allContributions(t, tracedByItself()) {
		if names := namedSettings(&part); names != nil {
			named[part.Name] = names
		}
	}
	difftest.Assert(t, "settings by part", shrunk, named)
}
