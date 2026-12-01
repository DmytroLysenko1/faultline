package natsjs_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	deadLetterStream  = "DLQ"
	streamDriftField  = "stream"
	windowDriftField  = "duplicate_window"
	versionDriftField = "config_version"
	newerDriftField   = "newer_topology"
	bytesDriftField   = "max_bytes"
	usedDriftField    = "used"
	configVersionMeta = "config_version"
	unlimitedBytes    = -1
	shrunkStreamBytes = 1 << 20
	overusedRecords   = 24
	overusedRecord    = 64 << 10
	adminCallBudget   = 5 * time.Second
	overusedLimit     = 1000
	overusedHeld      = 2500
	overusedRatio     = 2.5
)

func bothModes() []natsjs.VerifyMode {
	return []natsjs.VerifyMode{
		natsjs.VerifyShared,
		natsjs.VerifyProvisioned,
	}
}

type driftNames struct {
	Blocking []string
	Notes    []string
	Repaired bool
}

func namesOf(verified natsjs.Verification) driftNames {
	fieldsOf := func(drifts []natsjs.Drift) []string {
		var named []string
		for _, drift := range drifts {
			named = append(named, drift.Stream+" "+drift.Field)
		}
		return named
	}
	return driftNames{
		Blocking: fieldsOf(verified.Blocking),
		Notes:    fieldsOf(verified.Notes),
		Repaired: verified.RepairedByEnsure(),
	}
}

func adminCall(t *testing.T, call func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), adminCallBudget)
	defer cancel()
	if err := call(ctx); err != nil {
		t.Fatalf("admin call: %v", err)
	}
}

func editStream(t *testing.T, js jetstream.JetStream, name string, edit func(*jetstream.StreamConfig)) {
	t.Helper()
	adminCall(t, func(ctx context.Context) error {
		stream, err := js.Stream(ctx, name)
		if err != nil {
			return err
		}
		config := stream.CachedInfo().Config
		edit(&config)
		_, err = js.UpdateStream(ctx, config)
		return err
	})
}

func TestTheDuplicateWindowWaitsOnlyWhenShorter(t *testing.T) {
	partition := topologyOf(onePartition, oneReplica).Stream(firstPartition)
	tests := []struct {
		name   string
		window time.Duration
		want   driftNames
	}{
		{
			name:   "shorter than the role needs",
			window: testWindow / 2,
			want: driftNames{
				Blocking: []string{partition + " " + windowDriftField},
				Notes:    []string{partition + " " + windowDriftField},
				Repaired: true,
			},
		},
		{
			name:   "longer than the role needs",
			window: 2 * testWindow,
			want: driftNames{
				Notes: []string{partition + " " + windowDriftField},
			},
		},
	}
	for _, tt := range tests {
		for _, mode := range bothModes() {
			t.Run(tt.name+" "+string(mode), func(t *testing.T) {
				cluster := natsjstest.Start(t, singleNode)
				conn := ensured(t, cluster, topologyOf(onePartition, oneReplica))
				editStream(t, rawJetStream(t, cluster), partition, func(c *jetstream.StreamConfig) {
					c.Duplicates = tt.window
				})

				verified, _ := conn.VerifyTopology(t.Context(), topologyOf(onePartition, oneReplica), mode)

				if diff := cmp.Diff(tt.want, namesOf(verified)); diff != "" {
					t.Errorf("verification (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestVerifyTopologyNamesTheDeadLetterStream(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T, js jetstream.JetStream)
		want driftNames
	}{
		{
			name: "removed",
			args: func(t *testing.T, js jetstream.JetStream) {
				adminCall(t, func(ctx context.Context) error {
					return js.DeleteStream(ctx, deadLetterStream)
				})
			},
			want: driftNames{
				Blocking: []string{deadLetterStream + " " + streamDriftField},
				Repaired: true,
			},
		},
		{
			name: "a shorter window",
			args: func(t *testing.T, js jetstream.JetStream) {
				editStream(t, js, deadLetterStream, func(c *jetstream.StreamConfig) {
					c.Duplicates = time.Minute
				})
			},
			want: driftNames{
				Blocking: []string{deadLetterStream + " " + windowDriftField},
				Notes:    []string{deadLetterStream + " " + windowDriftField},
				Repaired: true,
			},
		},
		{
			name: "smaller max bytes",
			args: func(t *testing.T, js jetstream.JetStream) {
				editStream(t, js, deadLetterStream, func(c *jetstream.StreamConfig) {
					c.MaxBytes = shrunkStreamBytes
				})
			},
			want: driftNames{
				Notes: []string{deadLetterStream + " " + bytesDriftField},
			},
		},
	}
	for _, tt := range tests {
		for _, mode := range bothModes() {
			t.Run(tt.name+" "+string(mode), func(t *testing.T) {
				cluster := natsjstest.Start(t, singleNode)
				conn := ensured(t, cluster, topologyOf(onePartition, oneReplica))
				tt.args(t, rawJetStream(t, cluster))

				verified, _ := conn.VerifyTopology(t.Context(), topologyOf(onePartition, oneReplica), mode)

				if diff := cmp.Diff(tt.want, namesOf(verified)); diff != "" {
					t.Errorf("verification (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestAProvisionedVerifyWaitsOnAnOlderTopologyAndStopsOnANewer(t *testing.T) {
	partition := topologyOf(onePartition, oneReplica).Stream(firstPartition)
	tests := []struct {
		name         string
		mode         natsjs.VerifyMode
		streams      int
		rawVersion   string
		roleVersion  int
		want         driftNames
		wantDriftErr bool
	}{
		{
			name:        "an older topology in the shared mode",
			mode:        natsjs.VerifyShared,
			roleVersion: secondVersion,
			want: driftNames{
				Notes: []string{partition + " " + versionDriftField, deadLetterStream + " " + versionDriftField},
			},
		},
		{
			name:        "an older topology with creds",
			mode:        natsjs.VerifyProvisioned,
			roleVersion: secondVersion,
			want: driftNames{
				Blocking: []string{partition + " " + versionDriftField, deadLetterStream + " " + versionDriftField},
				Repaired: true,
			},
			wantDriftErr: true,
		},
		{
			name:        "a newer topology with creds",
			mode:        natsjs.VerifyProvisioned,
			streams:     secondVersion,
			roleVersion: firstVersion,
			want: driftNames{
				Blocking: []string{partition + " " + newerDriftField, deadLetterStream + " " + newerDriftField},
			},
			wantDriftErr: true,
		},
		{
			name:        "a version nats cannot read with creds",
			mode:        natsjs.VerifyProvisioned,
			rawVersion:  "v1",
			roleVersion: firstVersion,
			want: driftNames{
				Blocking: []string{partition + " " + newerDriftField},
			},
			wantDriftErr: true,
		},
		{
			name:        "the same topology with creds",
			mode:        natsjs.VerifyProvisioned,
			roleVersion: firstVersion,
			want:        driftNames{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode)
			provisioned := topologyOf(onePartition, oneReplica)
			provisioned.ConfigVersion = max(tt.streams, firstVersion)
			conn := ensured(t, cluster, provisioned)
			if tt.rawVersion != "" {
				editStream(t, rawJetStream(t, cluster), partition, func(c *jetstream.StreamConfig) {
					c.Metadata[configVersionMeta] = tt.rawVersion
				})
			}
			role := topologyOf(onePartition, oneReplica)
			role.ConfigVersion = tt.roleVersion

			verified, err := conn.VerifyTopology(t.Context(), role, tt.mode)

			if diff := cmp.Diff(tt.want, namesOf(verified)); diff != "" {
				t.Errorf("verification (-want +got):\n%s", diff)
			}
			if got := errors.Is(err, natsjs.ErrStreamDrift); got != tt.wantDriftErr {
				t.Errorf("err = %v, want a stream drift %v", err, tt.wantDriftErr)
			}
		})
	}
}

func TestOverUsedNamesAStreamHoldingMoreThanItsLimit(t *testing.T) {
	tests := []struct {
		name    string
		stream  string
		subject string
		limit   func(used uint64) int64
		want    []string
	}{
		{
			name:    "a limit below what it holds",
			stream:  "SPANS_P0",
			subject: "spans.p0",
			limit: func(_ uint64) int64 {
				return shrunkStreamBytes
			},
			want: []string{"1048576"},
		},
		{
			name:    "a limit exactly at what it holds",
			stream:  "SPANS_P0",
			subject: "spans.p0",
			limit: func(used uint64) int64 {
				return int64(used) //nolint:gosec // G115: the test stream holds a few MiB
			},
			want: nil,
		},
		{
			name:    "an unlimited stream",
			stream:  "SPANS_P0",
			subject: "spans.p0",
			limit: func(_ uint64) int64 {
				return unlimitedBytes
			},
			want: nil,
		},
		{
			name:    "a dead letter stream below what it holds",
			stream:  deadLetterStream,
			subject: "dlq.p0",
			limit: func(_ uint64) int64 {
				return shrunkStreamBytes
			},
			want: []string{"1048576"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := natsjstest.Start(t, singleNode)
			topology := topologyOf(onePartition, oneReplica)
			conn := ensured(t, cluster, topology)
			js := rawJetStream(t, cluster)
			payload := make([]byte, overusedRecord)
			for range overusedRecords {
				adminCall(t, func(ctx context.Context) error {
					_, err := js.Publish(ctx, tt.subject, payload)
					return err
				})
			}
			stream := tt.stream
			var used uint64
			adminCall(t, func(ctx context.Context) error {
				info, err := js.Stream(ctx, stream)
				if err != nil {
					return err
				}
				used = info.CachedInfo().State.Bytes
				return nil
			})
			editStream(t, js, stream, func(c *jetstream.StreamConfig) {
				c.MaxBytes = tt.limit(used)
			})

			overused, err := conn.OverUsed(t.Context(), topology)

			if err != nil {
				t.Fatalf("OverUsed: %v", err)
			}
			var limits []string
			for _, drift := range overused {
				if drift.Stream != stream || drift.Field != usedDriftField {
					t.Errorf("over used names %s %s, want %s %s", drift.Stream, drift.Field, stream, usedDriftField)
				}
				limits = append(limits, drift.Want)
			}
			if diff := cmp.Diff(tt.want, limits); diff != "" {
				t.Errorf("over used limits (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUsedAboveGivesARatioOnlyOverAPositiveLimit(t *testing.T) {
	type args struct {
		limit int64
		used  int64
	}
	tests := []struct {
		name string
		args args
		want []natsjs.Drift
	}{
		{
			name: "a limit below what it holds",
			args: args{
				limit: overusedLimit,
				used:  overusedHeld,
			},
			want: []natsjs.Drift{{
				Stream: deadLetterStream,
				Field:  usedDriftField,
				Want:   "1000",
				Got:    "2500",
				Ratio:  overusedRatio,
			}},
		},
		{
			name: "a zero limit",
			args: args{
				used: overusedHeld,
			},
			want: []natsjs.Drift{{
				Stream: deadLetterStream,
				Field:  usedDriftField,
				Want:   "0",
				Got:    "2500",
			}},
		},
		{
			name: "an unlimited stream",
			args: args{
				limit: unlimitedBytes,
				used:  overusedHeld,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := natsjs.UsedAbove(deadLetterStream, tt.args.limit, tt.args.used)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("UsedAbove (-want +got):\n%s", diff)
			}
		})
	}
}

func TestStoredBytesNeverTurnsNegative(t *testing.T) {
	tests := []struct {
		name string
		args uint64
		want int64
	}{
		{
			name: "bytes a stream holds",
			args: overusedHeld,
			want: overusedHeld,
		},
		{
			name: "more bytes than int64 holds",
			args: math.MaxUint64,
			want: math.MaxInt64,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			info := &jetstream.StreamInfo{
				State: jetstream.StreamState{
					Bytes: tt.args,
				},
			}
			if diff := cmp.Diff(tt.want, natsjs.StoredBytes(info)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
