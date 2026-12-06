package main

import (
	"crypto/tls"
	"errors"
	"log/slog"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/pkg/size"
	"github.com/DmytroLysenko1/faultline/pkg/sketch"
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
	envMemoryLimit       = "GOMEMLIMIT"
	defaultMemoryLimit   = 1632 * size.MiB
	manifestPodMemory    = 2 * size.GiB
	envSlackWindows      = "HORIZON_SLACK_WINDOWS"
	envEarlyFirePeriod   = "EARLY_FIRE_PERIOD"
	envMaxSeries         = "MAX_SERIES"
	envOperationsEach    = "MAX_OPERATIONS_PER_SERVICE"
	envSketchEntries     = "SKETCH_MAX_ENTRIES"
	envRouteRulesFile    = "ROUTE_RULES_FILE"
	envIngestRequestRate = "INGEST_MAX_REQUESTS_PER_SEC"
	envOTLPConnections   = "OTLP_GRPC_MAX_CONNECTIONS"

	defaultOTLPAddr          = "127.0.0.1:4317"
	defaultAPIAddr           = "127.0.0.1:8080"
	defaultIdleAdvanceAfter  = 35 * time.Second
	minIdleAdvanceAfter      = 100 * time.Millisecond
	maxIdleAdvanceAfter      = 5 * time.Minute
	defaultPairingTTL        = 10 * time.Second
	minPairingTTL            = time.Second
	maxPairingTTL            = 5 * time.Minute
	defaultMaxPending        = 100_000
	maxMaxPending            = 1_000_000
	defaultTombstoneTTL      = time.Minute
	minTombstoneTTL          = time.Second
	maxTombstoneTTL          = 10 * time.Minute
	defaultTombstoneMax      = 1_000_000
	maxTombstoneMax          = 5_000_000
	defaultGraphMaxNodes     = 10_000
	maxGraphMaxNodes         = 20_000
	defaultGraphMaxEdges     = 50_000
	maxGraphMaxEdges         = 100_000
	minCount                 = 1
	minAPIResponseBudget     = size.MiB
	defaultAPIResponseBudget = connectapi.DefaultResponseBudget
	maxAPIResponseBudget     = 1 << 30
	defaultWindowSize        = 10 * time.Second
	defaultWatermarkDelay    = 30 * time.Second
	defaultAllowedLateness   = 30 * time.Second
	defaultSlackWindows      = 2
	defaultEarlyFirePeriod   = time.Second
	defaultMaxSeries         = 100_000
	defaultOperationsEach    = 500
	defaultSketchEntries     = 8 << 20
	minWindowSize            = time.Second
	maxWindowSize            = 5 * time.Minute
	maxWatermarkDelay        = 5 * time.Minute
	maxAllowedLateness       = 10 * time.Minute
	maxSlackWindows          = 16
	minEarlyFirePeriod       = 100 * time.Millisecond
	maxMaxSeries             = 1_000_000
	maxOperationsEach        = 999
	minSketchEntries         = 1 << 20
	maxSketchEntries         = 256 << 20
)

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
	requestsPerSecond := reader.count(envIngestRequestRate, otlp.DefaultRequestsPerSecond, otlp.MaxRequestsPerSecond)
	maxConnections := reader.count(envOTLPConnections, otlp.DefaultMaxConnections, otlp.MaxMaxConnections)
	files := reader.tlsFiles(envOTLPTLSCertFile, envOTLPTLSKeyFile)
	reader.fields(otlp.ValidateKeyPair(files.CertFile, files.KeyFile))
	cfg := ingestConfig{
		RequestsPerSecond: requestsPerSecond,
		MaxConnections:    maxConnections,
		Certificate:       reader.load(envOTLPTLSCertFile, envOTLPTLSKeyFile, files),
	}
	reader.listenSecurity(address, cfg.Certificate)
	return cfg, errors.Join(reader.errs...)
}

func (r *envReader) listenSecurity(address string, certificate *tls.Certificate) {
	if r.failed[envOTLPTLSCertFile] || r.failed[envOTLPTLSKeyFile] {
		return
	}
	r.fields(otlp.ValidateListen(address, certificate))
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
	reader.fields(cfg.Validate())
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
	return reader.size(envAPIResponseBudget, defaultAPIResponseBudget, minAPIResponseBudget, maxAPIResponseBudget)
}

func idleAfter(reader *envReader) time.Duration {
	return reader.duration(envIdleAdvanceAfter, defaultIdleAdvanceAfter, minIdleAdvanceAfter, maxIdleAdvanceAfter)
}

func (cfg *graphConfig) Validate() error {
	limits := &cfg.Topology
	budget := graphservice.ValidateResponseBudget(cfg.APIResponseBudget, limits.MaxNodes, limits.MaxEdges)
	return errors.Join(partition.ValidateGraph(limits, cfg.IdleAfter), budget)
}

func fieldEnv() fieldNames {
	return fieldNames{
		matcher.FieldTTL:                 envPairingTTL,
		matcher.FieldMaxPending:          envPairingMaxPending,
		matcher.FieldTombstoneTTL:        envTombstoneTTL,
		tombstone.FieldMaxTombstones:     envTombstoneMax,
		traffic.FieldWindowSize:          envWindowSize,
		traffic.FieldEarlyFirePeriod:     envEarlyFirePeriod,
		traffic.FieldMaxNodes:            envGraphMaxNodes,
		traffic.FieldMaxEdges:            envGraphMaxEdges,
		traffic.FieldMaxSeries:           envMaxSeries,
		cardinality.FieldMaxPerService:   envOperationsEach,
		sketch.FieldMaxEntries:           envSketchEntries,
		graphservice.FieldResponseBudget: envAPIResponseBudget,
		partition.FieldIdleAfter:         envIdleAdvanceAfter,
		partition.FieldCheckpointDir:     envCheckpointDir,
		natsjs.FieldURLs:                 envNATSURL,
		natsjs.FieldName:                 envInstance,
		natsjs.FieldCredsFile:            envNATSCredsFile,
		natsjs.FieldTLSCAFile:            envNATSTLSCAFile,
		natsjs.FieldTLSCertFile:          envNATSTLSCertFile,
		natsjs.FieldTLSKeyFile:           envNATSTLSKeyFile,
		natsjs.FieldTimeouts:             envNATSConnectTimeout,
		otlp.FieldAddress:                envOTLPAddr,
		otlp.FieldTLSCertFile:            envOTLPTLSCertFile,
		otlp.FieldTLSKeyFile:             envOTLPTLSKeyFile,
	}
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
