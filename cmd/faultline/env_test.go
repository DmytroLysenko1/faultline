package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/envtabletest"
)

func invalidEnvRows() []envtabletest.Row {
	return []envtabletest.Row{
		{
			Name:    envOTLPAddr,
			Invalid: "nope",
		},
		{
			Name:    envOTLPHTTPAddr,
			Invalid: "nope",
		},
		{
			Name:    envAPIAddr,
			Invalid: "nope",
		},
		{
			Name:    envPprofAddr,
			Invalid: "nope",
		},
		{
			Name:    envOTLPTLSCertFile,
			Invalid: "",
		},
		{
			Name:    envOTLPTLSKeyFile,
			Invalid: "",
		},
		{
			Name:    envIngestRequestRate,
			Invalid: "-1",
		},
		{
			Name:    envOTLPConnections,
			Invalid: "-1",
		},
		{
			Name:    envHTTPConnections,
			Invalid: "-1",
		},
		{
			Name:    envPairingTTL,
			Invalid: "-10s",
		},
		{
			Name:    envPairingMaxPending,
			Invalid: "-1",
		},
		{
			Name:    envTombstoneTTL,
			Invalid: "-10s",
		},
		{
			Name:    envTombstoneMax,
			Invalid: "-1",
		},
		{
			Name:    envGraphMaxNodes,
			Invalid: "-1",
		},
		{
			Name:    envGraphMaxEdges,
			Invalid: "-1",
		},
		{
			Name:    envAPIResponseBudget,
			Invalid: "-1",
		},
		{
			Name:    envWindowSize,
			Invalid: "-10s",
		},
		{
			Name:    envWatermarkDelay,
			Invalid: "-10s",
		},
		{
			Name:    envAllowedLateness,
			Invalid: "-10s",
		},
		{
			Name:    envAllowedLateness,
			Invalid: "2562047h",
		},
		{
			Name:    envSlackWindows,
			Invalid: "300",
		},
		{
			Name:    envSlackWindows,
			Invalid: "-1",
		},
		{
			Name:    envEarlyFirePeriod,
			Invalid: "-10s",
		},
		{
			Name:    envMaxSeries,
			Invalid: "-1",
		},
		{
			Name:    envOperationsEach,
			Invalid: "-1",
		},
		{
			Name:    envSketchEntries,
			Invalid: "-1",
		},
		{
			Name:    envIdleAdvanceAfter,
			Invalid: "-10s",
		},
		{
			Name:    envLogLevel,
			Invalid: "loud",
		},
		{
			Name:    envSelfTracing,
			Invalid: "nope",
		},
		{
			Name:    envRouteRulesFile,
			Invalid: "missing.json",
		},
		{
			Name:    envNATSURL,
			Invalid: "nope",
		},
		{
			Name:    envNATSCredsFile,
			Invalid: "missing.creds",
		},
		{
			Name:    envNATSTLSCAFile,
			Invalid: "missing.pem",
		},
		{
			Name:    envNATSTLSCertFile,
			Invalid: "",
		},
		{
			Name:    envNATSTLSKeyFile,
			Invalid: "",
		},
		{
			Name:    envNATSInboxPrefix,
			Invalid: "a.*",
		},
		{
			Name:    envNATSConnectTimeout,
			Invalid: "-10s",
		},
		{
			Name:    envDirectoryAPIPrefix,
			Invalid: "a.*",
		},
		{
			Name:    envInstance,
			Invalid: "a.b",
		},
		{
			Name:    envTenant,
			Invalid: "not a tenant!",
		},
		{
			Name:    envPartitions,
			Invalid: "-1",
		},
		{
			Name:    envStreamReplicas,
			Invalid: "-1",
		},
		{
			Name:    envStreamCompression,
			Invalid: "zip",
		},
		{
			Name:    envStreamMaxBytes,
			Invalid: "-1",
		},
		{
			Name:    envFeedMaxBytes,
			Invalid: "-1",
		},
		{
			Name:    envDuplicateWindow,
			Invalid: "-10s",
		},
		{
			Name:    envPublishTimeout,
			Invalid: "-10s",
		},
		{
			Name:    envCheckpointDir,
			Invalid: "missing",
		},
		{
			Name:    envCheckpointInterval,
			Invalid: "-10s",
		},
		{
			Name:    envRecovery,
			Invalid: "maybe",
		},
		{
			Name:    envJournalMaxBytes,
			Invalid: "1",
		},
		{
			Name:    envJournalMaxBatches,
			Invalid: "1",
		},
		{
			Name:    envNATSWriteProbe,
			Invalid: "off",
		},
	}
}

func refusalLines(t *testing.T, row envtabletest.Row) []string {
	t.Helper()
	values := processorEnvironment(t, nil)
	values[row.Name] = row.Invalid
	var stderr bytes.Buffer
	if code := realMain(refusalProcess(t, commandAll, values, &stderr)); code != 2 {
		t.Errorf("exit code = %d, want 2", code)
	}
	return strings.Split(strings.TrimSuffix(stderr.String(), "\n"), "\n")
}

func TestOneInvalidVariablePrintsExactlyOneLineUnderItsOwnName(t *testing.T) {
	for _, row := range invalidEnvRows() {
		t.Run(row.Name+" "+row.Invalid, func(t *testing.T) {
			lines := refusalLines(t, row)
			if len(lines) != 1 || !strings.HasPrefix(lines[0], row.Name+": ") {
				t.Errorf("stderr = %q, want one line starting with %q", lines, row.Name+": ")
			}
		})
	}
}

func TestAnInvalidMemoryLimitPrintsExactlyOneLineThatNamesIt(t *testing.T) {
	lines := refusalLines(t, envtabletest.Row{
		Name:    envMemoryLimit,
		Invalid: "nope",
	})
	if len(lines) != 1 || !strings.Contains(lines[0], "GOMEMLIMIT") {
		t.Errorf("stderr = %q, want one line naming GOMEMLIMIT", lines)
	}
}
