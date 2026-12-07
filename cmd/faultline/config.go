package main

import (
	"crypto/tls"
	"errors"
	"log/slog"
	"maps"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/cardinality"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/matcher"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/tombstone"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/journal"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/partition"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/selftrace/selftraceunit"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphservice"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli"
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
	defaultPairingTTL        = 10 * time.Second
	defaultMaxPending        = 100_000
	defaultTombstoneTTL      = time.Minute
	defaultTombstoneMax      = 1_000_000
	defaultGraphMaxNodes     = 10_000
	defaultGraphMaxEdges     = 50_000
	defaultAPIResponseBudget = connectapi.DefaultResponseBudget
	defaultWindowSize        = 10 * time.Second
	defaultWatermarkDelay    = 30 * time.Second
	defaultAllowedLateness   = 30 * time.Second
	defaultSlackWindows      = 2
	defaultEarlyFirePeriod   = time.Second
	defaultMaxSeries         = 100_000
	defaultOperationsEach    = 500
	defaultSketchEntries     = 8 << 20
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
	requestsPerSecond := reader.rawCount(envIngestRequestRate, otlp.DefaultRequestsPerSecond)
	maxConnections := reader.rawCount(envOTLPConnections, otlp.DefaultMaxConnections)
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
		APIResponseBudget: reader.rawSize(envAPIResponseBudget, defaultAPIResponseBudget),
		IdleAfter:         reader.rawDuration(envIdleAdvanceAfter, defaultIdleAdvanceAfter),
	}
	reader.fields(cfg.Topology.ValidateServed())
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
	return cfg
}

func fieldEnv() fieldNames {
	names := graphFieldEnv()
	maps.Copy(names, ingestFieldEnv())
	return names
}

func graphFieldEnv() fieldNames {
	return fieldNames{
		matcher.FieldTTL:                  envPairingTTL,
		matcher.FieldMaxPending:           envPairingMaxPending,
		matcher.FieldTombstoneTTL:         envTombstoneTTL,
		tombstone.FieldMaxTombstones:      envTombstoneMax,
		traffic.FieldWindowSize:           envWindowSize,
		traffic.FieldWatermarkDelay:       envWatermarkDelay,
		traffic.FieldAllowedLateness:      envAllowedLateness,
		traffic.FieldSlackWindows:         envSlackWindows,
		traffic.FieldEarlyFirePeriod:      envEarlyFirePeriod,
		traffic.FieldMaxNodes:             envGraphMaxNodes,
		traffic.FieldMaxEdges:             envGraphMaxEdges,
		traffic.FieldMaxSeries:            envMaxSeries,
		cardinality.FieldMaxPerService:    envOperationsEach,
		sketch.FieldMaxEntries:            envSketchEntries,
		graphservice.FieldResponseBudget:  envAPIResponseBudget,
		partition.FieldIdleAfter:          envIdleAdvanceAfter,
		partition.FieldCheckpointDir:      envCheckpointDir,
		partition.FieldFeedMaxBytes:       envFeedMaxBytes,
		partition.FieldCheckpointInterval: envCheckpointInterval,
	}
}

func ingestFieldEnv() fieldNames {
	return fieldNames{
		natsjs.FieldURLs:                 envNATSURL,
		natsjs.FieldName:                 envInstance,
		natsjs.FieldPartitions:           envPartitions,
		natsjs.FieldReplicas:             envStreamReplicas,
		natsjs.FieldStreamSize:           envStreamMaxBytes,
		natsjs.FieldDuplicateWindow:      envDuplicateWindow,
		natsjs.FieldCredsFile:            envNATSCredsFile,
		natsjs.FieldTLSCAFile:            envNATSTLSCAFile,
		natsjs.FieldTLSCertFile:          envNATSTLSCertFile,
		natsjs.FieldTLSKeyFile:           envNATSTLSKeyFile,
		natsjs.FieldTimeouts:             envNATSConnectTimeout,
		journal.FieldPublishTimeout:      envPublishTimeout,
		journal.FieldTenant:              envTenant,
		tokenscli.FieldTenant:            envTenant,
		otlp.FieldAddress:                envOTLPAddr,
		otlp.FieldTLSCertFile:            envOTLPTLSCertFile,
		otlp.FieldTLSKeyFile:             envOTLPTLSKeyFile,
		otlp.FieldRequestsPerSecond:      envIngestRequestRate,
		otlp.FieldMaxConnections:         envOTLPConnections,
		selftraceunit.FieldEndpoint:      envSelfTracing,
		selftraceunit.FieldIngestAddress: envOTLPAddr,
	}
}

func topologyLimits(reader *envReader) topology.Limits {
	return topology.Limits{
		PairingTTL:              reader.rawDuration(envPairingTTL, defaultPairingTTL),
		MaxPending:              reader.rawCount(envPairingMaxPending, defaultMaxPending),
		TombstoneTTL:            reader.rawDuration(envTombstoneTTL, defaultTombstoneTTL),
		MaxTombstones:           reader.rawCount(envTombstoneMax, defaultTombstoneMax),
		MaxNodes:                reader.rawCount(envGraphMaxNodes, defaultGraphMaxNodes),
		MaxEdges:                reader.rawCount(envGraphMaxEdges, defaultGraphMaxEdges),
		Windows:                 windowsConfig(reader),
		EarlyFirePeriod:         reader.rawDuration(envEarlyFirePeriod, defaultEarlyFirePeriod),
		MaxSeries:               reader.rawCount(envMaxSeries, defaultMaxSeries),
		MaxOperationsPerService: reader.rawCount(envOperationsEach, defaultOperationsEach),
		SketchEntries:           reader.rawCount(envSketchEntries, defaultSketchEntries),
	}
}

func windowsConfig(reader *envReader) stream.Config {
	return stream.Config{
		Size:            reader.rawDuration(envWindowSize, defaultWindowSize),
		Delay:           reader.rawDuration(envWatermarkDelay, defaultWatermarkDelay),
		AllowedLateness: reader.rawDuration(envAllowedLateness, defaultAllowedLateness),
		SlackWindows:    reader.rawCount(envSlackWindows, defaultSlackWindows),
	}
}
