package main

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/signaltest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	provisionArg         = "provision"
	streamsNotReadyEvent = "nats.streams_not_ready"
	provisionerInstance  = "provisioner"
	provisionRounds      = 10
	provisionsPerRound   = 2
	objectStreamP0       = "OBJ_checkpoints_p0"
	spansStreamP0        = "SPANS_P0"
	leaseStream          = "KV_leases"
	shrunkStreamBytes    = 512 << 20
	shortStreamWindow    = time.Minute
	shortObjectWindow    = 30 * time.Second
	shortObjectBytes     = 64 << 20
	oversizedObjectBytes = 4 << 30
	shortLeaseTTL        = 10 * time.Second
	longLeaseTTL         = time.Minute
	largerStreamBytes    = "3GiB"
	longerStreamWindow   = "10m"
	largerGraph          = "11000"
	probeOutlivedBudget  = natsjs.ProbeBudget / 2
	unverifiedRetries    = 2
)

type provisionRun struct {
	Code    int
	Stderr  string
	Elapsed time.Duration
}

func provisionWithValues(values map[string]string) provisionRun {
	stderr := &logtest.Buffer{}
	began := time.Now()
	code := realMain(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   stderr,
		Hostname: podHostname,
	})
	return provisionRun{
		Code:    code,
		Stderr:  stderr.String(),
		Elapsed: time.Since(began),
	}
}

func provisionUntilVerified(values map[string]string) provisionRun {
	run := provisionWithValues(values)
	for range unverifiedRetries {
		if !unverified(run) {
			return run
		}
		run = provisionWithValues(values)
	}
	return run
}

func unverified(run provisionRun) bool {
	return run.Code == exitFailure && strings.Contains(run.Stderr, probeUnresolved)
}

func provisionerValues(t *testing.T, url string, extra map[string]string) map[string]string {
	t.Helper()
	return credsValues(t, url, provisionerInstance, extra)
}

func dropStream(t *testing.T, url, name string) {
	t.Helper()
	if err := natsjstest.JetStream(t, url).DeleteStream(t.Context(), name); err != nil {
		t.Fatalf("delete %s: %v", name, err)
	}
}

type strictView struct {
	Blocking        []natsjs.Drift
	Notes           []natsjs.Drift
	CheckpointNotes []natsjs.Drift
	LeaseNotes      []natsjs.Drift
}

func strictlyVerified(t *testing.T, values map[string]string) strictView {
	t.Helper()
	setup, err := loadProcessor(processOf(values), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	conn := dialTest(t, values[envNATSURL])
	verified, err := conn.VerifyTopology(t.Context(), setup.Partition.Streams)
	if err != nil {
		t.Errorf("VerifyTopology: %v", err)
	}
	stores := setup.Partition.Checkpoint(1)
	stores.Clock = clock.System{}
	store, checkpointNotes, err := checkpoint.Open(t.Context(), conn, natsjstest.Held{}, stores)
	if err != nil || store == nil {
		t.Errorf("provisioned checkpoint.Open: %v", err)
	}
	leases := setup.Partition.Lease(logtest.Logger(&logtest.Buffer{}))
	leases.Clock = clock.System{}
	held, leaseNotes, err := lease.Acquire(t.Context(), conn, leases)
	if err != nil || held == nil {
		t.Errorf("provisioned lease.Acquire: %v", err)
	}
	return strictView{
		Blocking:        verified.Blocking,
		Notes:           verified.Notes,
		CheckpointNotes: checkpointNotes,
		LeaseNotes:      leaseNotes,
	}
}

func TestProvisionWithAnInboxPrefixTheCredsDoNotAllowExitsWithTwo(t *testing.T) {
	url := startDenying(t, nil).URLs()[0]
	logs := &logtest.Buffer{}
	values := credsValues(t, url, rights.ProvisionerName, nil)
	values[envNATSInboxPrefix] = natsjs.RoleInboxPrefix(rights.ProcessorName)

	code := provisionCommand(&process{
		Args:     []string{provisionArg},
		Lookup:   environment(values),
		Stderr:   logs,
		Hostname: podHostname,
	})

	if code != exitConfig {
		t.Errorf("exit = %d, want %d:\n%s", code, exitConfig, logs.String())
	}
	difftest.Assert(t, "denials", []map[string]any{
		{
			"level":  "ERROR",
			"link":   "control",
			"prefix": "_INBOX.processor",
			"hint": "NATS_INBOX_PREFIX is outside the sub.allow of the creds or under their sub.deny; " +
				"take the value from the generator output",
		},
	}, logtest.Picked(logs.All(t, "nats.inbox_prefix_denied"), "level", "link", "prefix", "hint"))
}

func TestProvisionLeavesNothingForAStrictVerify(t *testing.T) {
	tests := []struct {
		name  string
		args  map[string]string
		drift func(t *testing.T, url string)
	}{
		{
			name: "the defaults",
		},
		{
			name: "a larger stream",
			args: map[string]string{
				envStreamMaxBytes: largerStreamBytes,
			},
		},
		{
			name: "a longer duplicate window",
			args: map[string]string{
				envDuplicateWindow: longerStreamWindow,
			},
		},
		{
			name: "s2 compression",
			args: map[string]string{
				envStreamCompression: "s2",
			},
		},
		{
			name: "a larger graph",
			args: map[string]string{
				envGraphMaxNodes: largerGraph,
			},
		},
		{
			name: "a shrunk stream with a short window",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shrunkStreamBytes
					c.Duplicates = shortStreamWindow
				})
			},
		},
		{
			name: "a removed dead-letter stream",
			drift: func(t *testing.T, url string) {
				dropStream(t, url, natsjs.DeadLetterStream)
			},
		},
		{
			name: "a short checkpoint bucket",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shortObjectBytes
					c.Duplicates = shortObjectWindow
				})
			},
		},
		{
			name: "an oversized checkpoint bucket",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = oversizedObjectBytes
				})
			},
		},
		{
			name: "a shorter lease TTL",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = shortLeaseTTL
					c.Duplicates = shortLeaseTTL
				})
			},
		},
		{
			name: "a longer lease TTL",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = longLeaseTTL
				})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := startNATS(t, singleNATSNode).URLs()[0]
			values := provisionerValues(t, url, tt.args)
			if tt.drift != nil {
				provisioned(t, values)
				tt.drift(t, url)
			}

			provisioned(t, values)

			if diff := cmp.Diff(strictView{}, strictlyVerified(t, values)); diff != "" {
				t.Errorf("strict verify after provision (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTwoConcurrentProvisionsConverge(t *testing.T) {
	for round := range provisionRounds {
		url := startNATS(t, singleNATSNode).URLs()[0]
		values := provisionerValues(t, url, nil)
		runs := make([]provisionRun, provisionsPerRound)
		var started sync.WaitGroup
		for index := range runs {
			started.Go(func() {
				runs[index] = provisionUntilVerified(values)
			})
		}
		started.Wait()

		for index, got := range runs {
			if got.Code != exitOK {
				t.Fatalf("round %d provision %d = %d, want %d:\n%s", round, index, got.Code, exitOK, got.Stderr)
			}
		}
		if diff := cmp.Diff(strictView{}, strictlyVerified(t, values)); diff != "" {
			t.Fatalf("round %d strict verify (-want +got):\n%s", round, diff)
		}
	}
}

const wantProvisionHint = "run faultline provision"

func roleValues(t *testing.T, url string) map[string]string {
	t.Helper()
	return credsValues(t, url, rights.ProcessorName, nil)
}

func TestAnIngesterWithCredsWaitsWithTheProvisionHint(t *testing.T) {
	url := startNATS(t, singleNATSNode).URLs()[0]
	setup, err := loadProcessor(processOf(roleValues(t, url)), clock.System{})
	if err != nil {
		t.Fatalf("loadProcessor: %v", err)
	}
	logs, notify := &logtest.Buffer{}, signaltest.NewNotify()
	life := rolestack.NewLifecycle(logtest.Logger(logs))
	options := testJournalOptions()
	options.Topology = setup.Partition.Streams
	conn, conns := connsOf(t)(connLayer(
		&setup.NATS,
		rights.ProcessorName,
		natsunit.PartitionWrites(),
		clock.System{},
		life,
		logtest.Logger(logs),
	))
	published, _ := journalLayer(conns, options, life, logtest.Logger(logs))
	done := rolestacktest.Start(t, rolestacktest.With(&rolestack.Stack{
		Layers: []rolestack.Layer{conn, published},
	}, life, logtest.Logger(logs)), notify.Context)

	waiting := logtest.LineWith(t, logs, streamsNotReadyEvent, "hint", wantProvisionHint)
	waittest.Eventually(t, "waiting with the provision hint", waiting)
	provisioned(t, provisionerValues(t, url, nil))
	waittest.Eventually(t, "serving after provision", life.Served)
	notify.Send()

	rolestacktest.AssertCode(t, <-done, rolestack.ExitOK, logs)
}
