package partition

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/rolestack/rolestacktest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/streamwait"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/logtest"
	"github.com/DmytroLysenko1/faultline/pkg/waittest"
)

const (
	spansStreamP0        = "SPANS_P0"
	objectStreamP0       = "OBJ_checkpoints_p0"
	leaseStream          = "KV_leases"
	streamAPIPrefix      = "$JS.API.STREAM."
	configVersionKey     = "config_version"
	runbookSection       = "runbook streams: changing partitions or replicas"
	topologyDriftEvent   = "nats.topology_drift"
	natsErrorEvent       = "nats.error"
	verifyStage          = "p0/verify_topology"
	olderConfigVersion   = "0"
	newerConfigVersion   = "2"
	remindersBeforeFix   = 3
	roleExitDeadline     = 20 * time.Second
	driftedMaxAge        = time.Hour
	shrunkStreamBytes    = 32 << 20
	shortStreamWindow    = time.Minute
	longStreamWindow     = 10 * time.Minute
	shortObjectWindow    = 30 * time.Second
	shortObjectBytes     = 1 << 20
	oversizedObjectBytes = 4 << 30
	shortLeaseTTL        = 10 * time.Second
	longLeaseTTL         = time.Minute
)

type drift func(t *testing.T, url string)

func dropStream(t *testing.T, url, name string) {
	t.Helper()
	if err := natsjstest.JetStream(t, url).DeleteStream(t.Context(), name); err != nil {
		t.Fatalf("delete %s: %v", name, err)
	}
}

func setConfigVersion(version string) func(*jetstream.StreamConfig) {
	return func(c *jetstream.StreamConfig) {
		c.Metadata[configVersionKey] = version
	}
}

func memoryLeaseBucket(t *testing.T, url string) {
	t.Helper()
	dropStream(t, url, leaseStream)
	_, err := natsjstest.JetStream(t, url).CreateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:  lease.Bucket,
		TTL:     leaseTTL,
		Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatalf("create a memory lease bucket: %v", err)
	}
}

func remindedWithHint(t *testing.T, logs *logtest.Buffer) func() bool {
	t.Helper()
	return func() bool {
		hinted := lo.Filter(logs.All(t, rolestack.EventStillWaiting), func(record map[string]any, _ int) bool {
			return record["state"] == string(rolestack.StateWaitingStreams) && record["hint"] == string(streamwait.Hint)
		})
		return len(hinted) >= remindersBeforeFix
	}
}

func streamAPIErrors(t *testing.T, logs *logtest.Buffer) []map[string]any {
	t.Helper()
	return lo.Filter(logs.All(t, natsErrorEvent), func(record map[string]any, _ int) bool {
		return strings.Contains(fmt.Sprint(record["error"]), streamAPIPrefix)
	})
}

func drifted(t *testing.T, config *Config, url string, change drift) *partitionRun {
	t.Helper()
	provisionPartition(t, config, url)
	change(t, url)
	return launchPartition(t, config, []string{url}, remindingEveryAttempt)
}

func waitingRun(t *testing.T, config *Config, url string, change drift) *partitionRun {
	t.Helper()
	if change == nil {
		return launchPartition(t, config, []string{url}, remindingEveryAttempt)
	}
	return drifted(t, config, url, change)
}

func TestAPartitionWaitsWithTheProvisionHintUntilProvisionRepairs(t *testing.T) {
	tests := []struct {
		name  string
		drift drift
	}{
		{
			name: "nothing provisioned",
		},
		{
			name: "a removed dead-letter stream",
			drift: func(t *testing.T, url string) {
				dropStream(t, url, natsjs.DeadLetterStream)
			},
		},
		{
			name: "an older topology",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, setConfigVersion(olderConfigVersion))
			},
		},
		{
			name: "a shorter duplicate window",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = shortStreamWindow
				})
			},
		},
		{
			name: "a smaller checkpoint bucket",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shortObjectBytes
				})
			},
		},
		{
			name: "a shorter checkpoint duplicate window",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = shortObjectWindow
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
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			config := integrationConfig(t)
			run := waitingRun(t, config, url, tt.drift)

			waittest.Eventually(t, "reminders with the hint", remindedWithHint(t, run.logs))
			select {
			case code := <-run.done:
				t.Fatalf("the partition exited with %d while waiting for provision:\n%s", code, run.logs.String())
			default:
			}
			if run.life.Served() {
				t.Fatalf("the partition served before provision repaired it:\n%s", run.logs.String())
			}
			provisionPartition(t, config, url)
			waittest.Eventually(t, "serving after provision", run.life.Served)
			run.stopCleanly(t)

			difftest.Assert(t, "nats errors on the stream API", []map[string]any(nil), streamAPIErrors(t, run.logs))
		})
	}
}

func TestAPartitionExitsWithTwoOnADriftOnlyAnOperatorCanFix(t *testing.T) {
	type want struct {
		diff  string
		stage string
	}
	tests := []struct {
		name  string
		drift drift
		want  want
	}{
		{
			name: "an immutable field",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxAge = driftedMaxAge
				})
			},
			want: want{
				diff:  "max_age",
				stage: verifyStage,
			},
		},
		{
			name: "a newer topology",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, setConfigVersion(newerConfigVersion))
			},
			want: want{
				diff:  spansStreamP0,
				stage: verifyStage,
			},
		},
		{
			name:  "a memory lease bucket",
			drift: memoryLeaseBucket,
			want: want{
				diff:  "storage Memory",
				stage: acquireStage,
			},
		},
		{
			name: "a checkpoint bucket with direct get flipped",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.AllowDirect = !c.AllowDirect
				})
			},
			want: want{
				diff:  objectStreamP0,
				stage: verifyStage,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			run := drifted(t, integrationConfig(t), url, tt.drift)

			select {
			case code := <-run.done:
				rolestacktest.AssertCode(t, code, rolestack.ExitConfig, run.logs)
			case <-time.After(roleExitDeadline):
				run.sig.Send()
				<-run.done
				t.Fatalf("the partition did not exit on drift:\n%s", run.logs.String())
			}
			found := run.logs.Event(t, topologyDriftEvent)
			for _, named := range []string{tt.want.diff, runbookSection, string(streamwait.Hint)} {
				if !strings.Contains(fmt.Sprint(found["diff"], found["hint"]), named) {
					t.Errorf("%s misses %q: %v", topologyDriftEvent, named, found)
				}
			}
			difftest.Assert(t, "stage", tt.want.stage, found["stage"])
			logtest.AssertErrors(t, run.logs, topologyDriftEvent)
		})
	}
}

func TestAPartitionServesOnCapacityDriftAndNamesIt(t *testing.T) {
	type want struct {
		diff  string
		ratio bool
	}
	tests := []struct {
		name  string
		drift drift
		want  want
	}{
		{
			name: "a shrunk stream",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shrunkStreamBytes
				})
			},
			want: want{
				diff: "max_bytes",
			},
		},
		{
			name: "a compressed stream",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Compression = jetstream.S2Compression
				})
			},
			want: want{
				diff: "compression",
			},
		},
		{
			name: "direct get turned on",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.AllowDirect = true
				})
			},
			want: want{
				diff: "allow_direct",
			},
		},
		{
			name: "a longer duplicate window",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, spansStreamP0, func(c *jetstream.StreamConfig) {
					c.Duplicates = longStreamWindow
				})
			},
			want: want{
				diff: "duplicate_window",
			},
		},
		{
			name: "an oversized checkpoint bucket",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
					c.MaxBytes = oversizedObjectBytes
				})
			},
			want: want{
				diff:  objectStreamP0,
				ratio: true,
			},
		},
		{
			name: "a longer lease TTL",
			drift: func(t *testing.T, url string) {
				natsjstest.EditStream(t, url, leaseStream, func(c *jetstream.StreamConfig) {
					c.MaxAge = longLeaseTTL
				})
			},
			want: want{
				diff:  lease.Bucket,
				ratio: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode).URLs()[0]
			run := drifted(t, integrationConfig(t), url, tt.drift)

			waittest.Eventually(t, "serving", run.life.Served)
			run.stopCleanly(t)

			notes := lo.Filter(run.logs.All(t, streamwait.EventStreamNotes), func(record map[string]any, _ int) bool {
				ratio, _ := record["ratio"].(float64)
				return strings.Contains(fmt.Sprint(record["diff"]), tt.want.diff) && ratio > 1 == tt.want.ratio
			})
			if len(notes) == 0 {
				t.Errorf("no %s names %q:\n%s", streamwait.EventStreamNotes, tt.want.diff, run.logs.String())
			}
		})
	}
}
