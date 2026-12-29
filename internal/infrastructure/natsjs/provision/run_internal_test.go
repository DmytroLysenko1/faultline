package provision

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/lease"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsunit/natsunittest"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights/rightstest"
	"github.com/DmytroLysenko1/faultline/pkg/clock"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/logtest"
)

const (
	singleNode            = 1
	openEpoch             = 1
	onePartition          = 1
	threePartitions       = 3
	checkpointWorstImage  = 8 << 20
	checkpointBucketBytes = 40 << 20
	checkpointUploadRate  = 64 << 20
	leaseTTL              = 25 * time.Second
	leaseLostAfter        = 20 * time.Second
	leaseRenewEvery       = 2500 * time.Millisecond
	leaseStep             = time.Second
	spansStreamP0         = "SPANS_P0"
	spansSubjectP0        = "spans.p0"
	objectStreamP0        = "OBJ_checkpoints_p0"
	objectChunkSubjectP0  = "$O.checkpoints_p0.C.held"
	heldRecordBytes       = 512 << 10
	heldRecords           = 24
	shrunkBelowHeldBytes  = 8 << 20
	oversizedObjectBytes  = 4 << 30
	fieldMaxAge           = "max_age"
	fieldUsed             = "used"
	runbookSection        = "runbook streams: changing partitions or replicas"
	fittingBucketBytes    = checkpointBucketBytes + checkpointBucketBytes/4
	unfittingBucketBytes  = 2 * checkpointBucketBytes
	tightStoreBytes       = rightstest.StreamBytes + natsjs.DeadLetterMaxBytes + checkpointBucketBytes*3/2
)

type provisioned struct {
	Code    rolestack.ExitCode
	Refusal string
}

func fullConfig(t *testing.T, user string, url string, logger *slog.Logger, partitions int) *Config {
	t.Helper()
	topology := rightstest.Topology()
	topology.Partitions = partitions
	return &Config{
		NATS:     natsunittest.Settings(t, rightstest.ConnOptions(t, user, url)),
		Topology: topology,
		Checkpoint: &checkpoint.Options{
			Topology:   topology,
			LeaseTTL:   leaseTTL,
			UploadRate: checkpointUploadRate,
			WorstImage: checkpointWorstImage,
			MaxBytes:   checkpointBucketBytes,
			SpoolDir:   t.TempDir(),
			Clock:      clock.System{},
		},
		Lease: &lease.Options{
			Topology:    topology,
			Instance:    rightstest.Instance(user),
			TTL:         leaseTTL,
			RenewEvery:  leaseRenewEvery,
			RetryEvery:  leaseStep,
			AttemptTime: leaseStep,
			LostAfter:   leaseLostAfter,
			Logger:      logger,
		},
		SizeEnvs: []string{journalSizeEnv, bucketSizeEnv},
		Logger:   logger,
	}
}

func provisionOnce(t *testing.T, config *Config) provisioned {
	t.Helper()
	code, refusal := Run(t.Context(), config)
	return provisioned{
		Code:    code,
		Refusal: difftest.ErrText(refusal),
	}
}

func mustProvision(t *testing.T, config *Config, logs *logtest.Buffer) {
	t.Helper()
	if got := provisionOnce(t, config); got.Code != rolestack.ExitOK || got.Refusal != "" {
		t.Fatalf("provision = %d, %v; want %d:\n%s", got.Code, got.Refusal, rolestack.ExitOK, logs.String())
	}
}

type strictView struct {
	Blocking        []natsjs.Drift
	Notes           []natsjs.Drift
	CheckpointNotes [][]natsjs.Drift
	LeaseNotes      []natsjs.Drift
}

func strictlyVerified(t *testing.T, url string, config *Config) strictView {
	t.Helper()
	conn := natsunittest.Dial(t, rightstest.ConnOptions(t, rights.ProvisionerName, url))
	verified, err := conn.VerifyTopology(t.Context(), config.Topology)
	if err != nil {
		t.Errorf("VerifyTopology: %v", err)
	}
	view := strictView{
		Blocking: verified.Blocking,
		Notes:    verified.Notes,
	}
	for partition := range uint16(config.Topology.Partitions) {
		options := partitionCheckpoint(config.Checkpoint, partition)
		options.Epoch = openEpoch
		_, notes, err := checkpoint.Open(t.Context(), conn, natsjstest.Held{}, options)
		if err != nil {
			t.Errorf("partition %d: checkpoint.Open after provision: %v", partition, err)
		}
		view.CheckpointNotes = append(view.CheckpointNotes, notes)
	}
	leases := *config.Lease
	leases.Clock = clock.System{}
	held, leaseNotes, err := lease.Acquire(t.Context(), conn, &leases)
	if err != nil || held == nil {
		t.Errorf("lease.Acquire after provision: %v", err)
	}
	view.LeaseNotes = leaseNotes
	return view
}

func TestProvisionCreatesEveryPartitionAndASecondRunFindsNothingToChange(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), threePartitions)

	first := provisionOnce(t, config)
	afterFirst := strictlyVerified(t, url, config)
	second := provisionOnce(t, config)
	afterSecond := strictlyVerified(t, url, config)

	clean := strictView{
		CheckpointNotes: [][]natsjs.Drift{nil, nil, nil},
	}
	difftest.Assert(t, "both runs and the strict view after each", []any{
		provisioned{
			Code: rolestack.ExitOK,
		},
		clean,
		provisioned{
			Code: rolestack.ExitOK,
		},
		clean,
	}, []any{first, afterFirst, second, afterSecond})
	difftest.Assert(t, "usage warnings", 0, len(logs.All(t, eventShrunkBelowUsage))+len(logs.All(t, eventUsedAboveWant)))
}

func goodbyeUnansweredAfter(t *testing.T, url, stream string) string {
	t.Helper()
	proxy := natsjstest.StartProxy(t, url)
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if strings.HasSuffix(f.Subject, stream) {
			proxy.AnswerNoFlushFromNow()
		}
		return natsjstest.Forward()
	})
	return proxy.URL()
}

func TestAProvisionWithAnUnansweredGoodbyeReportsDoneOnlyWhatIsThere(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	proxied := goodbyeUnansweredAfter(t, url, natsjs.KVStreamPrefix+lease.Bucket)
	config := fullConfig(t, rights.ProvisionerName, proxied, logtest.Logger(logs), onePartition)

	mustProvision(t, config, logs)

	natsunittest.AssertPublishCut(t, logs)
	clean := strictView{
		CheckpointNotes: [][]natsjs.Drift{nil},
	}
	difftest.Assert(t, "what the run reported as done", clean, strictlyVerified(t, url, config))
}

func TestARefusedProvisionWithAnUnansweredGoodbyeStaysRefused(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	mustProvision(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), logs)
	natsjstest.DriftMaxAge(t, url, spansStreamP0)
	proxied := goodbyeUnansweredAfter(t, url, spansStreamP0)

	got := provisionOnce(t, fullConfig(t, rights.ProvisionerName, proxied, logtest.Logger(logs), onePartition))

	natsunittest.AssertPublishCut(t, logs)
	difftest.Assert(t, "code", rolestack.ExitConfig, got.Code)
}

func TestProvisionWarnsWhenAStreamShrinksBelowWhatItHolds(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
	mustProvision(t, config, logs)
	publishHeld(t, url, spansSubjectP0, heldRecords)
	config.Topology.MaxBytesPerPartition = shrunkBelowHeldBytes

	mustProvision(t, config, logs)

	held := provisionedStream(t, url, spansStreamP0)
	difftest.Assert(t, "max bytes and records kept", []any{int64(shrunkBelowHeldBytes), uint64(heldRecords)}, []any{
		held.Config.MaxBytes,
		held.State.Msgs,
	})
	assertUsageWarn(t, logs, eventShrunkBelowUsage, spansStreamP0, strconv.Itoa(shrunkBelowHeldBytes))
}

func TestProvisionWarnsWhenACheckpointBucketHoldsMoreThanItWants(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
	mustProvision(t, config, logs)
	natsjstest.EditStream(t, url, objectStreamP0, func(c *jetstream.StreamConfig) {
		c.MaxBytes = oversizedObjectBytes
	})
	publishHeld(t, url, objectChunkSubjectP0, checkpointBucketBytes/heldRecordBytes+1)

	mustProvision(t, config, logs)

	kept := provisionedStream(t, url, objectStreamP0).Config.MaxBytes
	difftest.Assert(t, "max bytes left as found", int64(oversizedObjectBytes), kept)
	assertUsageWarn(t, logs, eventUsedAboveWant, objectStreamP0, strconv.Itoa(checkpointBucketBytes))
}

func TestProvisionWithRoleCredsExitsWithTwoAndCreatesNothing(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	proxy := natsjstest.StartProxy(t, url)
	probed := natsjs.StreamCreateGuard(natsjs.ProbeScope{})[0].Subject
	creates := countCreates(proxy, strings.TrimPrefix(probed, natsjstest.StreamCreateAPIPrefix), forwarded)
	config := fullConfig(t, rights.ProcessorName, proxy.URL(), logtest.Logger(&logtest.Buffer{}), onePartition)

	got := provisionOnce(t, config)

	difftest.Assert(t, "code, refusal, creates asked and streams", []any{
		provisioned{
			Code:    rolestack.ExitConfig,
			Refusal: streamCreateDenied,
		},
		int64(1),
		[]string(nil),
	}, []any{
		got,
		creates.Load(),
		natsjstest.StreamNames(t, url),
	})
}

func TestProvisionWithImmutableDriftExitsWithTwoAndLeavesTheStream(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode).URLs()[0]
	logs := &logtest.Buffer{}
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
	mustProvision(t, config, logs)
	natsjstest.DriftMaxAge(t, url, spansStreamP0)

	got := provisionOnce(t, config)

	drift := logs.Event(t, topologyDriftEvent)
	difftest.Assert(t, "code, refusal, drift event and the kept max age", []any{
		provisioned{
			Code: rolestack.ExitConfig,
		},
		true,
		natsjstest.DriftedMaxAge,
	}, []any{
		got,
		drift != nil,
		provisionedStream(t, url, spansStreamP0).Config.MaxAge,
	})
	difftest.Assert(t, "drift names max_age and the runbook", []any{true, true}, []any{
		strings.Contains(fmt.Sprint(drift), fieldMaxAge),
		strings.Contains(logs.String(), runbookSection),
	})
}

func TestProvisionTwiceOnAVolumeWithRoomForOneCheckpointBucket(t *testing.T) {
	tests := []struct {
		name    string
		args    int64
		want    int64
		wantErr string
	}{
		{
			name: "the same settings",
			args: checkpointBucketBytes,
			want: checkpointBucketBytes,
		},
		{
			name: "a larger checkpoint bucket the volume has room for",
			args: fittingBucketBytes,
			want: fittingBucketBytes,
		},
		{
			name:    "a larger checkpoint bucket the volume has no room for",
			args:    unfittingBucketBytes,
			want:    checkpointBucketBytes,
			wantErr: objectStreamP0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode, onATightVolume).URLs()[0]
			logs := &logtest.Buffer{}
			config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition)
			mustProvision(t, config, logs)
			publishHeld(t, url, objectChunkSubjectP0, heldRecords)
			config.Checkpoint.MaxBytes = tt.args

			second := provisionOnce(t, config)

			assertRefusalNames(t, second, tt.wantErr)
			held := provisionedStream(t, url, objectStreamP0)
			difftest.Assert(t, "bucket limit and chunks kept", []any{tt.want, uint64(heldRecords)}, []any{
				held.Config.MaxBytes,
				held.State.Msgs,
			})
		})
	}
}

func TestAFirstProvisionWithoutRoomNamesTheBucket(t *testing.T) {
	url := rightstest.StartNATS(t, singleNode, onATightVolume).URLs()[0]
	config := fullConfig(t, rights.ProvisionerName, url, logtest.Logger(&logtest.Buffer{}), onePartition)
	config.Checkpoint.MaxBytes = unfittingBucketBytes

	assertRefusalNames(t, provisionOnce(t, config), objectStreamP0)
}

func TestProvisionAcceptsABucketThatIsAlreadyThereOnATightVolume(t *testing.T) {
	tests := []struct {
		name        string
		args        func(*natsjstest.Frame) natsjstest.Verdict
		provisioned bool
	}{
		{
			name:        "another provision creates it between the read and the create",
			args:        missingAfterTheRoomCheck(1),
			provisioned: true,
		},
		{
			name:        "the read after the refused create does not see it yet",
			args:        missingAfterTheRoomCheck(2),
			provisioned: true,
		},
		{
			name: "the answer to the first create is lost",
			args: natsjstest.OnceOn(natsjstest.StreamCreateAPIPrefix+objectStreamP0, natsjstest.LoseReply),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := rightstest.StartNATS(t, singleNode, onATightVolume).URLs()[0]
			logs := &logtest.Buffer{}
			if tt.provisioned {
				mustProvision(t, fullConfig(t, rights.ProvisionerName, url, logtest.Logger(logs), onePartition), logs)
			}
			proxy := natsjstest.StartProxy(t, url)
			creates := countCreates(proxy, objectStreamP0, tt.args)
			config := fullConfig(t, rights.ProvisionerName, proxy.URL(), logtest.Logger(logs), onePartition)
			config.Checkpoint.MaxBytes = fittingBucketBytes

			mustProvision(t, config, logs)

			difftest.Assert(t, "a create was tried and the bucket limit", []any{true, int64(fittingBucketBytes)}, []any{
				creates.Load() > 0,
				provisionedStream(t, url, objectStreamP0).Config.MaxBytes,
			})
		})
	}
}

func missingAfterTheRoomCheck(times int64) func(*natsjstest.Frame) natsjstest.Verdict {
	missing := natsjstest.StreamMissing(objectStreamP0, times)
	var checked atomic.Bool
	return func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == natsjstest.StreamInfoAPIPrefix+objectStreamP0 && checked.CompareAndSwap(false, true) {
			return natsjstest.Forward()
		}
		return missing(f)
	}
}

func onATightVolume(options *server.Options) {
	options.JetStreamMaxStore = tightStoreBytes
}

func forwarded(*natsjstest.Frame) natsjstest.Verdict {
	return natsjstest.Forward()
}

func countCreates(
	proxy *natsjstest.Proxy,
	stream string,
	judge func(*natsjstest.Frame) natsjstest.Verdict,
) *atomic.Int64 {
	var creates atomic.Int64
	proxy.Intercept(func(f *natsjstest.Frame) natsjstest.Verdict {
		if f.Subject == natsjstest.StreamCreateAPIPrefix+stream {
			creates.Add(1)
		}
		return judge(f)
	})
	return &creates
}

func assertRefusalNames(t *testing.T, got provisioned, name string) {
	t.Helper()
	want := rolestack.ExitOK
	if name != "" {
		want = rolestack.ExitConfig
	}
	difftest.Assert(t, "exit code and a refusal only when it failed", []any{want, name != ""}, []any{
		got.Code,
		got.Refusal != "",
	})
	if !strings.Contains(got.Refusal, name) {
		t.Errorf("refusal %q does not name %s", got.Refusal, name)
	}
}

func publishHeld(t *testing.T, url, subject string, records int) {
	t.Helper()
	js := natsjstest.JetStream(t, url)
	payload := make([]byte, heldRecordBytes)
	for range records {
		if _, err := js.Publish(t.Context(), subject, payload); err != nil {
			t.Fatalf("publish %s: %v", subject, err)
		}
	}
}

func assertUsageWarn(t *testing.T, logs *logtest.Buffer, event, bucket, want string) {
	t.Helper()
	warnings := logs.All(t, event)
	if len(warnings) != 1 {
		t.Fatalf("want one %s, got:\n%s", event, logs.String())
	}
	warning := warnings[0]
	ratio, _ := warning["ratio"].(float64)
	used := fmt.Sprint(warning[fieldUsed])
	diff := bucket + " used: want " + want + ", nats has " + used
	difftest.Assert(t, event, []any{slog.LevelWarn.String(), bucket, want, diff, true}, []any{
		warning["level"],
		warning["bucket"],
		warning["want"],
		warning["diff"],
		ratio > 1,
	})
}

func provisionedStream(t *testing.T, url, name string) *jetstream.StreamInfo {
	t.Helper()
	info, found := natsjstest.StreamInfo(t, url, name)
	if !found {
		t.Fatalf("stream %s was not provisioned", name)
	}
	return info
}
