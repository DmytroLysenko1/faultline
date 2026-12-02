package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/stream"
)

const (
	envOTLPTLSCertFile   = "OTLP_TLS_CERT_FILE"
	envOTLPTLSKeyFile    = "OTLP_TLS_KEY_FILE"
	envOTLPAddr          = "OTLP_GRPC_ADDR"
	envAPIAddr           = "API_ADDR"
	envJournalMaxBytes   = "JOURNAL_MAX_BYTES"
	envJournalMaxBatches = "JOURNAL_MAX_BATCHES"
	envNATSWriteProbe    = "NATS_WRITE_PROBE"
	envIdleAdvanceAfter  = "IDLE_ADVANCE_AFTER"
	envPairingTTL        = "PAIRING_TTL"
	envPairingMaxPending = "PAIRING_MAX_PENDING"
	envTombstoneTTL      = "TOMBSTONE_TTL"
	envTombstoneMax      = "TOMBSTONE_MAX"
	envGraphMaxNodes     = "GRAPH_MAX_NODES"
	envGraphMaxEdges     = "GRAPH_MAX_EDGES"
	envLogLevel          = "LOG_LEVEL"
	envSelfTracing       = "SELF_TRACING_ENDPOINT"
	envAPIResponseBudget = "API_RESPONSE_BUDGET"
	envWindowSize        = "WINDOW_SIZE"
	envWatermarkDelay    = "WATERMARK_DELAY"
	envAllowedLateness   = "ALLOWED_LATENESS"
	envSlackWindows      = "HORIZON_SLACK_WINDOWS"
	envEarlyFirePeriod   = "EARLY_FIRE_PERIOD"
	envMaxSeries         = "MAX_SERIES"
	envOperationsEach    = "MAX_OPERATIONS_PER_SERVICE"
	envSketchEntries     = "SKETCH_MAX_ENTRIES"
	envRouteRulesFile    = "ROUTE_RULES_FILE"
	envIngestRequestRate = "INGEST_MAX_REQUESTS_PER_SEC"
	envOTLPConnections   = "OTLP_GRPC_MAX_CONNECTIONS"
	worstResponseAtLimit = "the worst response at the graph limits"

	defaultOTLPAddr         = "127.0.0.1:4317"
	defaultAPIAddr          = "127.0.0.1:8080"
	defaultIdleAdvanceAfter = 35 * time.Second
	minIdleAdvanceAfter     = 100 * time.Millisecond
	maxIdleAdvanceAfter     = 5 * time.Minute
	defaultPairingTTL       = 10 * time.Second
	minPairingTTL           = time.Second
	maxPairingTTL           = 5 * time.Minute
	defaultMaxPending       = 100_000
	maxMaxPending           = 1_000_000
	defaultTombstoneTTL     = time.Minute
	minTombstoneTTL         = time.Second
	maxTombstoneTTL         = 10 * time.Minute
	defaultTombstoneMax     = 1_000_000
	maxTombstoneMax         = 5_000_000
	defaultGraphMaxNodes    = 10_000
	maxGraphMaxNodes        = 20_000
	defaultGraphMaxEdges    = 50_000
	maxGraphMaxEdges        = 100_000
	minCount                = 1
	minAPIResponseBudget    = mib
	maxAPIResponseBudget    = 1 << 30
	defaultWindowSize       = 10 * time.Second
	defaultWatermarkDelay   = 30 * time.Second
	defaultAllowedLateness  = 30 * time.Second
	defaultSlackWindows     = 2
	defaultEarlyFirePeriod  = time.Second
	defaultMaxSeries        = 100_000
	defaultOperationsEach   = 500
	defaultSketchEntries    = 8 << 20
	minWindowSize           = time.Second
	maxWindowSize           = 5 * time.Minute
	windowsDivide           = time.Hour
	maxWatermarkDelay       = 5 * time.Minute
	maxAllowedLateness      = 10 * time.Minute
	maxSlackWindows         = 16
	minEarlyFirePeriod      = 100 * time.Millisecond
	maxMaxSeries            = 1_000_000
	maxOperationsEach       = 999
	minSketchEntries        = 1 << 20
	maxSketchEntries        = 256 << 20
)

var errNotLoopback = errors.New("is not a loopback IP literal and needs TLS")

type Config struct {
	OTLPAddr            string
	APIAddr             string
	RouteRulesFile      string
	RouteRules          *operation.Rules
	LogLevel            slog.Level
	SelfTracingEndpoint string
}

type graphConfig struct {
	Topology          topology.Limits
	APIResponseBudget int64
	IdleAfter         time.Duration
}

type ingestConfig struct {
	RequestsPerSecond int
	MaxConnections    int
	Certificate       *tls.Certificate
}

func loadIngest(lookup lookupFunc, address string) (ingestConfig, error) {
	reader := newEnvReader(lookup)
	cfg := ingestConfig{
		RequestsPerSecond: reader.count(envIngestRequestRate, otlp.DefaultRequestsPerSecond, otlp.MaxRequestsPerSecond),
		MaxConnections:    reader.count(envOTLPConnections, otlp.DefaultMaxConnections, otlp.MaxMaxConnections),
		Certificate:       reader.keyPair(envOTLPTLSCertFile, envOTLPTLSKeyFile),
	}
	reader.listenSecurity(address, cfg.Certificate)
	return cfg, errors.Join(reader.errs...)
}

func (r *envReader) listenSecurity(address string, certificate *tls.Certificate) {
	if r.failed[envOTLPTLSCertFile] || r.failed[envOTLPTLSKeyFile] ||
		certificate != nil || loopbackLiteral(address) {
		return
	}
	r.fail(envOTLPAddr, fmt.Errorf("%q %w, set %s and %s", address, errNotLoopback, envOTLPTLSCertFile, envOTLPTLSKeyFile))
}

func loopbackLiteral(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	parsed, err := netip.ParseAddr(host)
	return err == nil && parsed.IsLoopback()
}

type removedVariable struct {
	name string
	hint string
}

func Load(lookup lookupFunc) (Config, error) {
	reader := newEnvReader(lookup)
	cfg := sharedConfig(reader)
	reader.refuseRemoved(removedVariables())
	return cfg, errors.Join(reader.errs...)
}

func removedVariables() []removedVariable {
	return []removedVariable{
		{
			name: envJournalMaxBytes,
			hint: "use " + envFeedMaxBytes,
		},
		{
			name: envJournalMaxBatches,
			hint: "the feed is bounded by " + envFeedMaxBytes + " alone",
		},
		{
			name: envNATSWriteProbe,
			hint: "the write probe always enforces",
		},
	}
}

func loadGraph(lookup lookupFunc) (graphConfig, error) {
	reader := newEnvReader(lookup)
	cfg := graphConfig{
		Topology:          topologyLimits(reader),
		APIResponseBudget: responseBudget(reader),
		IdleAfter:         idleAfter(reader),
	}
	graphChecks(reader, &cfg)
	return cfg, errors.Join(reader.errs...)
}

func sharedConfig(reader *envReader) Config {
	cfg := Config{
		OTLPAddr:            reader.address(envOTLPAddr, defaultOTLPAddr),
		APIAddr:             reader.address(envAPIAddr, defaultAPIAddr),
		RouteRulesFile:      reader.path(envRouteRulesFile),
		LogLevel:            reader.level(envLogLevel, slog.LevelInfo),
		SelfTracingEndpoint: reader.endpoint(envSelfTracing),
	}
	reader.distinct(envSelfTracing, cfg.SelfTracingEndpoint, envOTLPAddr, cfg.OTLPAddr)
	return cfg
}

func responseBudget(reader *envReader) int64 {
	return reader.size(envAPIResponseBudget, connectapi.DefaultResponseBudget, minAPIResponseBudget, maxAPIResponseBudget)
}

func idleAfter(reader *envReader) time.Duration {
	return reader.duration(envIdleAdvanceAfter, defaultIdleAdvanceAfter, minIdleAdvanceAfter, maxIdleAdvanceAfter)
}

func graphChecks(reader *envReader, cfg *graphConfig) {
	topology := &cfg.Topology
	reader.notBelow(envTombstoneTTL, topology.TombstoneTTL, envPairingTTL, topology.PairingTTL)
	reader.atLeast(envAPIResponseBudget, cfg.APIResponseBudget, worstResponseAtLimit,
		graphservice.ResponseWeight(topology.MaxNodes, topology.MaxEdges))
	reader.divides(envWindowSize, topology.Windows.Size, windowsDivide)
	reader.valid(envWindowSize, topology.Windows.Validate())
	reader.notAbove(envEarlyFirePeriod, topology.EarlyFirePeriod, envWindowSize, topology.Windows.Size)
	reader.notBelow(envIdleAdvanceAfter, cfg.IdleAfter, envEarlyFirePeriod, topology.EarlyFirePeriod)
	reader.powerOfTwo(envSketchEntries, int64(topology.SketchEntries))
}

func topologyLimits(reader *envReader) topology.Limits {
	return topology.Limits{
		PairingTTL:              reader.duration(envPairingTTL, defaultPairingTTL, minPairingTTL, maxPairingTTL),
		MaxPending:              reader.count(envPairingMaxPending, defaultMaxPending, maxMaxPending),
		TombstoneTTL:            reader.duration(envTombstoneTTL, defaultTombstoneTTL, minTombstoneTTL, maxTombstoneTTL),
		MaxTombstones:           reader.count(envTombstoneMax, defaultTombstoneMax, maxTombstoneMax),
		MaxNodes:                reader.count(envGraphMaxNodes, defaultGraphMaxNodes, maxGraphMaxNodes),
		MaxEdges:                reader.count(envGraphMaxEdges, defaultGraphMaxEdges, maxGraphMaxEdges),
		Windows:                 windowsConfig(reader),
		EarlyFirePeriod:         reader.duration(envEarlyFirePeriod, defaultEarlyFirePeriod, minEarlyFirePeriod, maxWindowSize),
		MaxSeries:               reader.count(envMaxSeries, defaultMaxSeries, maxMaxSeries),
		MaxOperationsPerService: reader.count(envOperationsEach, defaultOperationsEach, maxOperationsEach),
		SketchEntries:           reader.countWithin(envSketchEntries, defaultSketchEntries, minSketchEntries, maxSketchEntries),
	}
}

func windowsConfig(reader *envReader) stream.Config {
	return stream.Config{
		Size:            reader.duration(envWindowSize, defaultWindowSize, minWindowSize, maxWindowSize),
		Delay:           reader.duration(envWatermarkDelay, defaultWatermarkDelay, 0, maxWatermarkDelay),
		AllowedLateness: reader.duration(envAllowedLateness, defaultAllowedLateness, 0, maxAllowedLateness),
		SlackWindows:    reader.count(envSlackWindows, defaultSlackWindows, maxSlackWindows),
	}
}
