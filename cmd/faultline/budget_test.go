package main

import (
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/membudget"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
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

func TestBudgetAtTheManifestLimit(t *testing.T) {
	tests := []struct {
		Name    string
		Args    map[string]string
		WantErr error
	}{
		{
			Name: "defaults fit the manifest limit",
			Args: map[string]string{},
		},
		{
			Name: "every variable in range but the sum over the limit",
			Args: map[string]string{
				envFeedMaxBytes:      "512MiB",
				envTombstoneMax:      "5000000",
				envPairingMaxPending: "1000000",
			},
			WantErr: membudget.ErrOverBudget,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if err := membudget.Check(allContributions(t, tt.Args), manifestMemoryLimit); !errors.Is(err, tt.WantErr) {
				t.Errorf("Check = %v, want %v", err, tt.WantErr)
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
	assertRefusedWithTheLine(t, commandAll, processorEnvironment(t, map[string]string{
		envHTTPConnections: "52",
	}), "worst-case memory exceeds the budget: 1387.8 MiB > 85% of GOMEMLIMIT 1632.0 MiB, "+
		"raise it to at least 1633MiB or reduce a part: otlp requests 440.0 MiB (fixed), "+
		"pairing, graph and traffic 403.9 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES, PAIRING_MAX_PENDING, TOMBSTONE_MAX, "+
		"MAX_SERIES, SKETCH_MAX_ENTRIES, WATERMARK_DELAY, ALLOWED_LATENESS, HORIZON_SLACK_WINDOWS or raise WINDOW_SIZE), "+
		"api responses 256.0 MiB (lower API_RESPONSE_BUDGET to 255MiB), "+
		"feed credit and pull 88.0 MiB (lower FEED_MAX_BYTES to 63MiB), records before pubAck 60.0 MiB (fixed), "+
		"otlp http connections 47.0 MiB (lower OTLP_HTTP_MAX_CONNECTIONS to 51 or empty OTLP_HTTP_ADDR), "+
		"batch apply 27.8 MiB (fixed), snapshots 23.9 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), "+
		"otlp connections 20.3 MiB (lower OTLP_GRPC_MAX_CONNECTIONS to 3), nats connections 16.1 MiB (fixed), "+
		"checkpoint 3.5 MiB (lower GRAPH_MAX_NODES, GRAPH_MAX_EDGES), token directory 0.8 MiB (fixed), "+
		"admission tokens 0.4 MiB (fixed)")
}

func advisedValues(refusal string) map[string]string {
	advised := map[string]string{}
	for _, found := range regexp.MustCompile(`lower (\w+) to (\w+)`).FindAllStringSubmatch(refusal, -1) {
		advised[found[1]] = found[2]
	}
	if found := regexp.MustCompile(`raise it to at least (\w+)`).FindStringSubmatch(refusal); found != nil {
		advised[envMemoryLimit] = found[1]
	}
	return advised
}

func sizeOf(t *testing.T, raw string) int64 {
	t.Helper()
	bytes, err := size.Parse(raw, size.ConfigUnits())
	if err != nil {
		t.Fatalf("the size %s: %v", raw, err)
	}
	return bytes
}

func overWith(t *testing.T, contributions contributionsOf, limit string, values map[string]string) bool {
	t.Helper()
	return errors.Is(membudget.Check(contributions(t, values), sizeOf(t, limit)), membudget.ErrOverBudget)
}

type contributionsOf func(t *testing.T, values map[string]string) []membudget.Contribution

func TestEveryAdvisedValueFitsAndTheNextOneDoesNot(t *testing.T) {
	type args struct {
		contributions contributionsOf
		limit         string
		values        map[string]string
	}
	tests := []struct {
		name string
		args args
		want map[string]string
		next map[string]string
	}{
		{
			name: "all with one HTTP connection too many",
			args: args{
				contributions: allContributions,
				limit:         "1632MiB",
				values: map[string]string{
					envHTTPConnections: "52",
				},
			},
			want: map[string]string{
				envHTTPConnections:   "51",
				envOTLPConnections:   "3",
				envAPIResponseBudget: "255MiB",
				envFeedMaxBytes:      "63MiB",
				envMemoryLimit:       "1633MiB",
			},
			next: map[string]string{
				envHTTPConnections:   "52",
				envOTLPConnections:   "4",
				envAPIResponseBudget: "256MiB",
				envFeedMaxBytes:      "64MiB",
				envMemoryLimit:       "1632MiB",
			},
		},
		{
			name: "all with the most HTTP connections",
			args: args{
				contributions: allContributions,
				limit:         "1632MiB",
				values: map[string]string{
					envHTTPConnections: "1024",
				},
			},
			want: map[string]string{
				envHTTPConnections: "51",
				envMemoryLimit:     "2667MiB",
			},
			next: map[string]string{
				envHTTPConnections: "52",
				envMemoryLimit:     "2666MiB",
			},
		},
		{
			name: "an ingester with one HTTP connection too many",
			args: args{
				contributions: ingesterContributions,
				limit:         "1632MiB",
				values: map[string]string{
					envHTTPConnections: "810",
				},
			},
			want: map[string]string{
				envHTTPConnections: "809",
				envOTLPConnections: "63",
				envMemoryLimit:     "1633MiB",
			},
			next: map[string]string{
				envHTTPConnections: "810",
				envOTLPConnections: "64",
				envMemoryLimit:     "1632MiB",
			},
		},
		{
			name: "an ingester with less memory than its defaults need",
			args: args{
				contributions: ingesterContributions,
				limit:         "838MiB",
			},
			want: map[string]string{
				envHTTPConnections: "63",
				envOTLPConnections: "63",
				envMemoryLimit:     "839MiB",
			},
			next: map[string]string{
				envHTTPConnections: "64",
				envOTLPConnections: "64",
				envMemoryLimit:     "838MiB",
			},
		},
		{
			name: "a processor with less memory than its defaults need",
			args: args{
				contributions: processorContributions,
				limit:         "1130MiB",
			},
			want: map[string]string{
				envAPIResponseBudget: "252MiB",
				envFeedMaxBytes:      "60MiB",
				envMemoryLimit:       "1134MiB",
			},
			next: map[string]string{
				envAPIResponseBudget: "253MiB",
				envFeedMaxBytes:      "61MiB",
				envMemoryLimit:       "1133MiB",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			refusal := budgetRefusal(t, tt.args.contributions(t, tt.args.values), sizeOf(t, tt.args.limit))
			difftest.Assert(t, "advised values", tt.want, advisedValues(refusal))
			overBudget := func(setting, value string) bool {
				if setting == envMemoryLimit {
					return overWith(t, tt.args.contributions, value, tt.args.values)
				}
				changed := map[string]string{}
				maps.Copy(changed, tt.args.values)
				changed[setting] = value
				return overWith(t, tt.args.contributions, tt.args.limit, changed)
			}
			for setting := range tt.want {
				difftest.Assert(t, setting+" over the budget as advised and one step on", []bool{false, true}, []bool{
					overBudget(setting, tt.want[setting]),
					overBudget(setting, tt.next[setting]),
				})
			}
		})
	}
}

func TestAResponseBudgetThatTheNextStartRefusesIsNotAdvised(t *testing.T) {
	refusal := budgetRefusal(t, allContributions(t, map[string]string{
		envHTTPConnections: "70",
	}), defaultMemoryLimit)
	const want = "api responses 256.0 MiB (lower API_RESPONSE_BUDGET, not enough alone)"
	if !strings.Contains(refusal, want) {
		t.Errorf("the refusal does not hold %q: %s", want, refusal)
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
	base := membudgettest.BytesByPart(allContributions(t, tracedByItself()))
	shrunk := map[string][]string{}
	for _, name := range slices.Sorted(maps.Keys(tuned)) {
		values := tracedByItself()
		values[name] = tuned[name]
		changed := membudgettest.BytesByPart(allContributions(t, values))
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

func settingsWithoutAMemoryValue() []string {
	return []string{
		envAPIAddr,
		envCheckpointDir,
		envInstance,
		envNATSCredsFile,
		envNATSTLSCAFile,
		envNATSTLSCertFile,
		envNATSTLSKeyFile,
		envNATSURL,
		envOTLPAddr,
		envOTLPTLSCertFile,
		envOTLPTLSKeyFile,
		envPartitions,
		envPprofAddr,
		envRouteRulesFile,
		envTenant,
	}
}

func TestEveryPartNamesExactlyTheSettingsThatShrinkIt(t *testing.T) {
	tuned := map[string]string{
		envPairingTTL:         "5s",
		envPairingMaxPending:  "50000",
		envTombstoneTTL:       "12s",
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
		envPublishTimeout:     "1s",
		envDuplicateWindow:    "10m",
		envOTLPHTTPAddr:       "",
		envStreamReplicas:     "3",
		envStreamMaxBytes:     "1GiB",
		envNATSConnectTimeout: "5s",
	}
	known := slices.Concat(settingsWithoutAMemoryValue(), slices.Collect(maps.Keys(tuned)))
	settings := slices.Collect(maps.Values(fieldEnv()))
	slices.Sort(settings)
	difftest.Assert(t, "every setting of the program, tried here or without a memory value",
		slices.Compact(settings), slices.Sorted(slices.Values(known)))
	shrunk := settingsThatShrink(t, tuned)
	named := map[string][]string{}
	for _, part := range allContributions(t, tracedByItself()) {
		if names := namedSettings(&part); names != nil {
			named[part.Name] = names
		}
	}
	difftest.Assert(t, "settings by part", shrunk, named)
}
