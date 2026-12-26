package main

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/span"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/record"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/pkg/membudget/membudgettest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

const (
	belowWorstResponse   = "1MiB"
	pairingAboveTomb     = "2s"
	tombstoneBelowPair   = "1s"
	brokenTenant         = "not a tenant!"
	oldJournalBytes      = "256MiB"
	oldJournalBatches    = "100"
	removedJournalBytes  = "JOURNAL_MAX_BYTES: removed, use FEED_MAX_BYTES"
	removedJournalBatchs = "JOURNAL_MAX_BATCHES: removed, the feed is bounded by FEED_MAX_BYTES alone"
	oldWriteProbe        = "warn"
	removedWriteProbe    = "NATS_WRITE_PROBE: removed, the write probe always enforces"
)

func roleConfigRows() []struct {
	name string
	args map[string]string
	want string
} {
	return []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "a tombstone ttl below the pairing ttl",
			args: map[string]string{
				envPairingTTL:   pairingAboveTomb,
				envTombstoneTTL: tombstoneBelowPair,
			},
			want: "TOMBSTONE_TTL: 1s must not be below PAIRING_TTL (2s)",
		},
		{
			name: "an api response budget below the worst response",
			args: map[string]string{
				envAPIResponseBudget: belowWorstResponse,
			},
			want: "API_RESPONSE_BUDGET: 1048576 must not be below the worst response at the graph limits (258002560)",
		},
		{
			name: "the old journal byte limit points to the feed",
			args: map[string]string{
				envJournalMaxBytes: oldJournalBytes,
			},
			want: removedJournalBytes,
		},
		{
			name: "the old journal batch limit is removed",
			args: map[string]string{
				envJournalMaxBatches: oldJournalBatches,
			},
			want: removedJournalBatchs,
		},
		{
			name: "the old write probe mode is removed",
			args: map[string]string{
				envNATSWriteProbe: oldWriteProbe,
			},
			want: removedWriteProbe,
		},
	}
}

func TestTheAllCommandRefusesItsConfigWithCodeTwo(t *testing.T) {
	tests := append(roleConfigRows(), []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "a publish timeout that does not parse",
			args: map[string]string{
				envPublishTimeout: "abc",
			},
			want: `PUBLISH_TIMEOUT: invalid duration "abc", want e.g. 10s`,
		},
	}...)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRefusedWithTheLine(t, commandAll, processorEnvironment(t, tt.args), tt.want)
		})
	}
}

func TestTheProcessorRefusesTheGraphAndSharedChecksWithCodeTwo(t *testing.T) {
	for _, tt := range roleConfigRows() {
		t.Run(tt.name, func(t *testing.T) {
			assertRefusedWithTheLine(t, commandProcessor, processorEnvironment(t, tt.args), tt.want)
		})
	}
}

func TestTheIngesterRefusesTheSharedChecksWithCodeTwo(t *testing.T) {
	tests := []struct {
		name string
		args map[string]string
		want string
	}{
		{
			name: "the old journal byte limit points to the feed",
			args: map[string]string{
				envJournalMaxBytes: oldJournalBytes,
			},
			want: removedJournalBytes,
		},
		{
			name: "the old journal batch limit is removed",
			args: map[string]string{
				envJournalMaxBatches: oldJournalBatches,
			},
			want: removedJournalBatchs,
		},
		{
			name: "the old write probe mode is removed",
			args: map[string]string{
				envNATSWriteProbe: oldWriteProbe,
			},
			want: removedWriteProbe,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertRefusedWithTheLine(t, commandIngester, processorEnvironment(t, tt.args), tt.want)
		})
	}
}

func builtRole[S any](values map[string]string, recipe roleRecipe[S]) error {
	current := processOf(values)
	current.Stderr = io.Discard
	current.ReadCgroup = membudgettest.NoCgroup
	current.SetMemoryLimit = (&recordedLimit{}).setLimit
	_, err := prepareRole(current, recipe)
	return err
}

func assertRefusedWithTheLine(t *testing.T, command string, values map[string]string, want string) {
	t.Helper()
	assertRefusedWithTheLines(t, command, values, []string{want})
}

func assertRefusedWithTheLines(t *testing.T, command string, values map[string]string, want []string) {
	t.Helper()
	var stderr bytes.Buffer
	code := realMain(refusalProcess(t, command, values, &stderr))
	difftest.Assert(t, "refusal", refusalOutcome{
		Code:    exitConfig,
		Refusal: strings.Join(want, "\n") + "\n",
	}, refusalOutcome{
		Code:    code,
		Refusal: stderr.String(),
	})
}

func refusalProcess(t *testing.T, command string, values map[string]string, stderr io.Writer) *process {
	t.Helper()
	passed, pass := context.WithCancel(t.Context())
	t.Cleanup(pass)
	watch := &pastRefusalWatch{
		Out:  stderr,
		Pass: pass,
	}
	return &process{
		Args: []string{
			command,
		},
		Lookup:         environment(values),
		ReadBuild:      noBuildRecord,
		ReadCgroup:     membudgettest.NoCgroup,
		SetMemoryLimit: (&recordedLimit{}).setLimit,
		Stderr:         watch,
		Hostname:       podHostname,
		Notify: func(parent context.Context) (context.Context, context.CancelFunc) {
			return stopWhenPassed(parent, passed)
		},
	}
}

type pastRefusalWatch struct {
	Out  io.Writer
	Pass context.CancelFunc
}

func (w *pastRefusalWatch) Write(line []byte) (int, error) {
	if passesTheRefusals(line) {
		w.Pass()
	}
	return w.Out.Write(line)
}

func passesTheRefusals(line []byte) bool {
	if bytes.Contains(line, []byte(`"msg":"`+natsunit.EventUnreachable+`"`)) {
		return true
	}
	return bytes.Contains(line, []byte(`"msg":"`+rolestack.EventState+`"`)) &&
		slices.ContainsFunc(statesPastTheRefusals(), func(state rolestack.State) bool {
			return bytes.Contains(line, []byte(`"state":"`+string(state)+`"`))
		})
}

func statesPastTheRefusals() []rolestack.State {
	return []rolestack.State{
		rolestack.StateWaitingStreams,
		rolestack.StateWaitingLease,
		rolestack.StateWaitingTokens,
		rolestack.StateRestoring,
		rolestack.StateServing,
	}
}

func stopWhenPassed(parent, passed context.Context) (context.Context, context.CancelFunc) {
	stopped, stop := context.WithCancel(parent)
	unwatch := context.AfterFunc(passed, stop)
	return stopped, func() {
		unwatch()
		stop()
	}
}

func assertAllRefusedBeforeItsStack(t *testing.T, current process) {
	t.Helper()
	if len(current.Args) != 1 || current.Args[0] != commandAll {
		return
	}
	current.SetMemoryLimit = (&recordedLimit{}).setLimit
	current.Stderr = io.Discard
	if _, err := prepareRole(&current, allRole()); err == nil {
		t.Fatalf("all accepted its config and memory budget, realMain would start its stack and dial NATS")
	}
}

func TestAllNamesOperationsWithItsRouteRules(t *testing.T) {
	cluster := provisionedNATS(t)
	values := allEnvironment(t, cluster.URLs())
	values[envRouteRulesFile] = routerulestest.Write(t, routerulestest.Catalog)
	run := startAll(t, values)

	response, err := run.exporter(t).Export(t.Context(), routedRequest())
	if err != nil {
		t.Fatalf("Export: %v", err)
	}

	difftest.Assert(t, "rejected spans", int64(0), response.PartialSuccess().RejectedSpans())
	var got []string
	for _, stored := range streamSpans(t, cluster.URLs()[0], run.setup.Journal.Topology) {
		got = append(got, stored.Operation.Name)
	}
	difftest.Assert(t, "operations in the stream the graph reads", []string{routedTemplate}, got)
	run.sig.Send()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
}

func streamSpans(t *testing.T, url string, streams natsjs.Topology) []span.Span {
	t.Helper()
	js := natsjstest.JetStream(t, url)
	var found []span.Span
	for partition := range uint16(streams.Partitions) {
		stream, err := js.Stream(t.Context(), streams.Stream(partition))
		if err != nil {
			t.Fatalf("stream %d: %v", partition, err)
		}
		for sequence := range stream.CachedInfo().State.LastSeq {
			stored, err := stream.GetMsg(t.Context(), sequence+1)
			if err != nil {
				t.Fatalf("GetMsg %d: %v", sequence+1, err)
			}
			found = append(found, recordSpans(t, stored.Data, partition)...)
		}
	}
	return found
}

func recordSpans(t *testing.T, data []byte, partition uint16) []span.Span {
	t.Helper()
	header, err := record.ReadHeader(data, partition, recordFootprint)
	if err != nil {
		t.Fatalf("ReadHeader: %v", err)
	}
	spans, err := record.Decode(data, header)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	return spans
}

func TestAllServesOnOneNATSConnection(t *testing.T) {
	cluster := provisionedNATS(t)
	run := startAll(t, allEnvironment(t, cluster.URLs()))

	connections, err := cluster.Servers[0].Connz(&server.ConnzOptions{})
	if err != nil {
		t.Fatalf("Connz: %v", err)
	}

	run.sig.Send()
	rolestacktest.AssertCode(t, <-run.done, rolestack.ExitOK, run.logs)
	instance := run.setup.NATS.Instance
	want := []string{
		instance + "-control",
		instance + "-feed",
		instance + "-publish",
	}
	names := lo.Map(connections.Conns, func(open *server.ConnInfo, _ int) string {
		return open.Name
	})
	got := slices.Sorted(slices.Values(names))
	difftest.Assert(t, "client connections to NATS while serving, one natsjs connection", want, got)
}

func TestAPairingTTLAboveTheAllTombstoneDefaultIsRefusedOnlyByAll(t *testing.T) {
	values := processorEnvironment(t, map[string]string{
		envPairingTTL: "20s",
	})

	assertRefusedWithTheLine(t, commandAll, values, "TOMBSTONE_TTL: 15s must not be below PAIRING_TTL (20s)")
	if err := builtRole(values, processorRole()); err != nil {
		t.Errorf("the processor refused PAIRING_TTL 20s under its own TOMBSTONE_TTL default: %v", err)
	}
}
