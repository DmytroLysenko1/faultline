package natsjs_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
)

const (
	testMaxBytes    = 64 << 20
	testWindow      = 5 * time.Minute
	oneReplica      = 1
	threeReplicas   = 3
	evenReplicas    = 2
	firstVersion    = 1
	twoPartitions   = 2
	firstPartition  = uint16(0)
	secondPartition = uint16(1)
)

func topologyOf(partitions, replicas int) natsjs.Topology {
	return natsjs.Topology{
		Partitions:           partitions,
		Replicas:             replicas,
		MaxBytesPerPartition: testMaxBytes,
		DuplicateWindow:      testWindow,
		Compression:          natsjs.CompressionNone,
		ConfigVersion:        firstVersion,
	}
}

func TestTopologyRefusesWhatTheStreamsCannotCarry(t *testing.T) {
	valid := topologyOf(twoPartitions, threeReplicas)
	tests := []struct {
		name    string
		args    func(*natsjs.Topology)
		want    []string
		wantErr error
	}{
		{
			name: "valid",
			args: func(*natsjs.Topology) {},
		},
		{
			name: "no partitions",
			args: func(t *natsjs.Topology) {
				t.Partitions = 0
			},
			want:    []string{"natsjs.Partitions: 0 partitions, want 1..256"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "more partitions than routing allows",
			args: func(t *natsjs.Topology) {
				t.Partitions = natsjs.MaxPartitions + 1
			},
			want:    []string{"natsjs.Partitions: 257 partitions, want 1..256"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a stream of exactly one message",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 8 << 20
			},
		},
		{
			name: "a stream smaller than one message",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 8<<20 - 1
			},
			want: []string{
				"natsjs.MaxBytesPerPartition: 8388607B must not be below 8MiB",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "the shortest dedup window",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = time.Nanosecond
			},
		},
		{
			name: "no dedup window",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = 0
			},
			want:    []string{"natsjs.DuplicateWindow: 0s must not be below 1ns"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "no config version",
			args: func(t *natsjs.Topology) {
				t.ConfigVersion = 0
			},
			want:    []string{"natsjs.ConfigVersion: 0 must be positive"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "an unknown compression",
			args: func(t *natsjs.Topology) {
				t.Compression = natsjs.CompressionS2 + 1
			},
			want:    []string{"natsjs.Compression: 2 is not a known compression"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "every broken field is reported",
			args: func(t *natsjs.Topology) {
				t.Partitions = 0
				t.Replicas = evenReplicas
			},
			want: []string{
				"natsjs.Partitions: 0 partitions, want 1..256",
				"natsjs.Replicas: 2 replicas, want 1, 3 or 5",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topology := valid
			tt.args(&topology)

			err := topology.Validate()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheServedTopologyKeepsEveryFieldInItsRange(t *testing.T) {
	tests := []struct {
		name    string
		args    func(*natsjs.Topology)
		want    []string
		wantErr error
	}{
		{
			name: "the served topology",
			args: func(*natsjs.Topology) {},
		},
		{
			name: "more partitions than the processor serves",
			args: func(t *natsjs.Topology) {
				t.Partitions = twoPartitions
			},
			want: []string{
				"natsjs.Partitions: 2 partitions, want 1 until the processor serves more",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "no partitions",
			args: func(t *natsjs.Topology) {
				t.Partitions = 0
			},
			want: []string{
				"natsjs.Partitions: 0 partitions, want 1 until the processor serves more",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "an even replica count",
			args: func(t *natsjs.Topology) {
				t.Replicas = evenReplicas
			},
			want:    []string{"natsjs.Replicas: 2 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a stream just below one GiB",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 1<<30 - 1
			},
			want:    []string{"natsjs.MaxBytesPerPartition: 1073741823B must not be below 1GiB"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a stream of one GiB",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 1 << 30
			},
		},
		{
			name: "a stream of 256 GiB",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 256 << 30
			},
		},
		{
			name: "a stream just above 256 GiB",
			args: func(t *natsjs.Topology) {
				t.MaxBytesPerPartition = 256<<30 + 1
			},
			want:    []string{"natsjs.MaxBytesPerPartition: 274877906945B must not be above 256GiB"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a negative dedup window",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = -10 * time.Second
			},
			want: []string{
				"natsjs.DuplicateWindow: -10s must not be below 5m0s",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a dedup window just below five minutes",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = 5*time.Minute - time.Nanosecond
			},
			want: []string{
				"natsjs.DuplicateWindow: 4m59.999999999s must not be below 5m0s",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "a dedup window of five minutes",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = 5 * time.Minute
			},
		},
		{
			name: "a dedup window of fifteen minutes",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = 15 * time.Minute
			},
		},
		{
			name: "a dedup window just above fifteen minutes",
			args: func(t *natsjs.Topology) {
				t.DuplicateWindow = 15*time.Minute + time.Nanosecond
			},
			want: []string{
				"natsjs.DuplicateWindow: 15m0.000000001s must not be above 15m0s",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "no config version",
			args: func(t *natsjs.Topology) {
				t.ConfigVersion = 0
			},
			want:    []string{"natsjs.ConfigVersion: 0 must be positive"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "an unknown compression",
			args: func(t *natsjs.Topology) {
				t.Compression = natsjs.CompressionS2 + 1
			},
			want:    []string{"natsjs.Compression: 2 is not a known compression"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "every broken field is reported",
			args: func(t *natsjs.Topology) {
				t.Partitions = twoPartitions
				t.Replicas = evenReplicas
				t.MaxBytesPerPartition = 8 << 20
				t.DuplicateWindow = time.Minute
			},
			want: []string{
				"natsjs.Partitions: 2 partitions, want 1 until the processor serves more",
				"natsjs.Replicas: 2 replicas, want 1, 3 or 5",
				"natsjs.MaxBytesPerPartition: 8MiB must not be below 1GiB",
				"natsjs.DuplicateWindow: 1m0s must not be below 5m0s",
			},
			wantErr: natsjs.ErrInvalidTopology,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topology := servedTopology()
			tt.args(&topology)

			err := topology.ValidateServed()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateServed = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReplicaCountsFormAQuorum(t *testing.T) {
	tests := []struct {
		name    string
		args    int
		want    []string
		wantErr error
	}{
		{
			name:    "a negative count",
			args:    -1,
			want:    []string{"natsjs.Replicas: -1 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name:    "no replicas",
			args:    0,
			want:    []string{"natsjs.Replicas: 0 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "one replica",
			args: 1,
		},
		{
			name:    "two replicas",
			args:    2,
			want:    []string{"natsjs.Replicas: 2 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name:    "four replicas",
			args:    4,
			want:    []string{"natsjs.Replicas: 4 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name: "five replicas",
			args: 5,
		},
		{
			name:    "six replicas",
			args:    6,
			want:    []string{"natsjs.Replicas: 6 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name:    "seven replicas",
			args:    7,
			want:    []string{"natsjs.Replicas: 7 replicas, want 1, 3 or 5"},
			wantErr: natsjs.ErrInvalidTopology,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := natsjs.ValidateReplicas(tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateReplicas = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, fielderrtest.Render(err)); diff != "" {
				t.Errorf("refusals (-want +got):\n%s", diff)
			}
		})
	}
}

func servedTopology() natsjs.Topology {
	topology := topologyOf(natsjs.ServedPartitions, threeReplicas)
	topology.MaxBytesPerPartition = 2 << 30
	return topology
}

func TestEveryPartitionHasItsOwnStreamAndSubject(t *testing.T) {
	topology := topologyOf(twoPartitions, oneReplica)

	got := []string{
		topology.Stream(firstPartition), topology.Subject(firstPartition),
		topology.Stream(secondPartition), topology.Subject(secondPartition),
	}

	want := []string{"SPANS_P0", "spans.p0", "SPANS_P1", "spans.p1"}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("names (-want +got):\n%s", diff)
	}
}

func TestACompressionIsParsedFromItsName(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    natsjs.Compression
		wantErr error
	}{
		{
			name: "none",
			args: "none",
			want: natsjs.CompressionNone,
		},
		{
			name: "s2",
			args: "s2",
			want: natsjs.CompressionS2,
		},
		{
			name:    "a name the stream does not know",
			args:    "zstd",
			want:    natsjs.CompressionNone,
			wantErr: natsjs.ErrUnknownCompression,
		},
		{
			name:    "a known name in the wrong case",
			args:    "S2",
			want:    natsjs.CompressionNone,
			wantErr: natsjs.ErrUnknownCompression,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := natsjs.ParseCompression(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ParseCompression = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("ParseCompression (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnknownCompressionNamesTheKnownOnes(t *testing.T) {
	_, err := natsjs.ParseCompression("zstd")

	type refusal struct {
		Line    string
		Refused bool
	}
	_, refused := errors.AsType[*fielderr.Error](err)
	want := refusal{
		Line:    `"zstd" is not a known compression, want none or s2`,
		Refused: true,
	}
	if diff := cmp.Diff(want, refusal{
		Line:    err.Error(),
		Refused: refused,
	}); diff != "" {
		t.Errorf("refusal (-want +got):\n%s", diff)
	}
}

func TestAPartitionIsLabelledWithItsDecimalNumber(t *testing.T) {
	want := []string{"p0", "p10", "p255"}
	got := []string{natsjs.PartitionLabel(0), natsjs.PartitionLabel(10), natsjs.PartitionLabel(255)}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("labels (-want +got):\n%s", diff)
	}
}
