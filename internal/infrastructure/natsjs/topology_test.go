package natsjs_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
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
		wantErr error
	}{
		{name: "valid", args: func(*natsjs.Topology) {}},
		{name: "no partitions", args: func(t *natsjs.Topology) { t.Partitions = 0 }, wantErr: natsjs.ErrInvalidTopology},
		{name: "more partitions than routing allows", args: func(t *natsjs.Topology) {
			t.Partitions = natsjs.MaxPartitions + 1
		}, wantErr: natsjs.ErrInvalidTopology},
		{name: "an even replica count", args: func(t *natsjs.Topology) { t.Replicas = 2 },
			wantErr: natsjs.ErrInvalidTopology},
		{name: "more replicas than a quorum needs", args: func(t *natsjs.Topology) { t.Replicas = 7 },
			wantErr: natsjs.ErrInvalidTopology},
		{name: "a stream smaller than one message", args: func(t *natsjs.Topology) {
			t.MaxBytesPerPartition = natsjs.MaxMessageBytes - 1
		}, wantErr: natsjs.ErrInvalidTopology},
		{name: "no dedup window", args: func(t *natsjs.Topology) { t.DuplicateWindow = 0 },
			wantErr: natsjs.ErrInvalidTopology},
		{name: "no config version", args: func(t *natsjs.Topology) { t.ConfigVersion = 0 },
			wantErr: natsjs.ErrInvalidTopology},
		{name: "an unknown compression", args: func(t *natsjs.Topology) { t.Compression = natsjs.CompressionS2 + 1 },
			wantErr: natsjs.ErrInvalidTopology},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topology := valid
			tt.args(&topology)

			err := topology.Validate()

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Validate = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestTheServedTopologyNamesTheFieldItRefuses(t *testing.T) {
	tests := []struct {
		name    string
		args    natsjs.Topology
		want    fielderr.Name
		wantErr error
	}{
		{
			name: "the served partition count",
			args: topologyOf(natsjs.ServedPartitions, threeReplicas),
		},
		{
			name:    "more partitions than the processor serves",
			args:    topologyOf(twoPartitions, threeReplicas),
			want:    natsjs.FieldPartitions,
			wantErr: natsjs.ErrInvalidTopology,
		},
		{
			name:    "an even replica count",
			args:    topologyOf(natsjs.ServedPartitions, evenReplicas),
			want:    natsjs.FieldReplicas,
			wantErr: natsjs.ErrInvalidTopology,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.args.ValidateServed()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateServed = %v, want %v", err, tt.wantErr)
			}
			var got fielderr.Name
			if refusal, ok := errors.AsType[*fielderr.Error](err); ok {
				got = refusal.Field
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("field (-want +got):\n%s", diff)
			}
		})
	}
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
