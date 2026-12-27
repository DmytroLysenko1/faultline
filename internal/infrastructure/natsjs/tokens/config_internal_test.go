package tokens

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/samber/lo"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/natsjstest"
)

const (
	singleReplica = 1
	threeReplicas = 3
)

var serverFilledFields = []string{"Name", "Description", "MaxConsumers", "ConsumerLimits", "Metadata", "Template"}

func TestEveryStreamConfigFieldHasAClass(t *testing.T) {
	desired := desiredConfig(threeReplicas)
	for field := range reflect.TypeFor[jetstream.StreamConfig]().Fields() {
		t.Run(field.Name, func(t *testing.T) {
			actual := desiredConfig(threeReplicas)
			changeField(t, reflect.ValueOf(&actual).Elem().FieldByIndex(field.Index))
			verdict := checkConfig(&desired, &actual)

			want := []string{field.Name}
			if slices.Contains(serverFilledFields, field.Name) {
				want = nil
			}
			if diff := cmp.Diff(want, verdict.notes()); diff != "" {
				t.Errorf("a change of %s must be reported under its own name in exactly one class, "+
					"or the field must be listed as server-filled (-want +got):\n%s", field.Name, diff)
			}
		})
	}
}

func changeField(t *testing.T, value reflect.Value) {
	t.Helper()
	switch value.Kind() {
	case reflect.Bool:
		value.SetBool(!value.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		value.SetInt(lo.Ternary[int64](value.IsZero(), 1, 0))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		value.SetUint(lo.Ternary[uint64](value.IsZero(), 1, 0))
	case reflect.String:
		value.SetString(value.String() + "changed")
	case reflect.Slice:
		value.Set(reflect.MakeSlice(value.Type(), 1, 1))
	case reflect.Pointer:
		value.Set(reflect.New(value.Type().Elem()))
	case reflect.Map:
		value.Set(reflect.MakeMapWithSize(value.Type(), 1))
		value.SetMapIndex(reflect.Zero(value.Type().Key()), reflect.Zero(value.Type().Elem()))
	case reflect.Struct:
		value.Set(reflect.Zero(value.Type()))
	default:
		t.Fatalf("no way to change a %s field", value.Kind())
	}
}

func TestCheckConfigTable(t *testing.T) {
	type want struct {
		BlocksReading []string
		Strict        []string
		Warn          []string
		Irreversible  bool
		Drifted       bool
	}
	tests := []struct {
		name   string
		change func(c *jetstream.StreamConfig)
		want   want
	}{
		{name: "the desired config", change: func(*jetstream.StreamConfig) {}},
		{
			name:   "another subject may inject grants",
			change: func(c *jetstream.StreamConfig) { c.Subjects = []string{">"} },
			want:   want{BlocksReading: []string{"Subjects"}, Drifted: true},
		},
		{
			name:   "a source may inject grants",
			change: func(c *jetstream.StreamConfig) { c.Sources = []*jetstream.StreamSource{{Name: "X"}} },
			want:   want{BlocksReading: []string{"Sources"}, Drifted: true},
		},
		{
			name:   "unlimited messages lift the memory bound",
			change: func(c *jetstream.StreamConfig) { c.MaxMsgs = -1 },
			want:   want{BlocksReading: []string{"MaxMsgs"}, Drifted: true},
		},
		{
			name: "an age limit hides grants",
			change: func(c *jetstream.StreamConfig) {
				c.MaxAge = natsjstest.DriftedMaxAge
			},
			want: want{
				BlocksReading: []string{"MaxAge"},
				Drifted:       true,
			},
		},
		{
			name:   "interest retention hides grants",
			change: func(c *jetstream.StreamConfig) { c.Retention = jetstream.InterestPolicy },
			want:   want{BlocksReading: []string{"Retention"}, Drifted: true},
		},
		{
			name:   "no ack is strict for commands only",
			change: func(c *jetstream.StreamConfig) { c.NoAck = true },
			want:   want{Strict: []string{"NoAck"}, Drifted: true},
		},
		{
			name:   "a short duplicate window is strict",
			change: func(c *jetstream.StreamConfig) { c.Duplicates = MinDuplicates - time.Nanosecond },
			want:   want{Strict: []string{"Duplicates"}, Drifted: true},
		},
		{
			name:   "a longer duplicate window is fine",
			change: func(c *jetstream.StreamConfig) { c.Duplicates = time.Hour },
		},
		{
			name:   "replicas and placement only warn",
			change: func(c *jetstream.StreamConfig) { c.Replicas = 5; c.Placement = &jetstream.Placement{Cluster: "east"} },
			want:   want{Warn: []string{"Replicas", "Placement"}},
		},
		{
			name:   "deny purge makes revocation impossible",
			change: func(c *jetstream.StreamConfig) { c.DenyPurge = true },
			want:   want{Warn: []string{"DenyPurge"}, Irreversible: true},
		},
		{
			name:   "a sealed bucket is irreversible",
			change: func(c *jetstream.StreamConfig) { c.Sealed = true },
			want:   want{Warn: []string{"Sealed"}, Irreversible: true},
		},
		{
			name: "server filled fields are ignored",
			change: func(c *jetstream.StreamConfig) {
				c.MaxConsumers = -1
				c.Metadata = map[string]string{
					"_nats.ver": server.VERSION,
				}
				c.Description = "tokens"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := desiredConfig(threeReplicas)
			actual := desiredConfig(threeReplicas)
			tt.change(&actual)
			verdict := checkConfig(&desired, &actual)
			got := want{
				BlocksReading: verdict.byClass[classBlocksReading],
				Strict:        verdict.byClass[classStrict],
				Warn:          slices.Concat(verdict.byClass[classWarn], verdict.byClass[classIrreversible]),
				Irreversible:  verdict.irreversible(),
				Drifted:       verdict.drifted(),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("verdict mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRepairedFixesOnlyDriftAndKeepsTheOperatorsFields(t *testing.T) {
	actual := desiredConfig(threeReplicas)
	actual.MaxMsgs = -1
	actual.NoAck = true
	actual.Duplicates = time.Second
	actual.Placement = &jetstream.Placement{Cluster: "east", Tags: []string{"ssd"}}
	actual.Compression = jetstream.S2Compression
	actual.Description = "kept"
	want := desiredConfig(threeReplicas)
	want.Placement = actual.Placement
	want.Compression = jetstream.S2Compression
	want.Description = "kept"
	if diff := cmp.Diff(want, repaired(&actual, singleReplica)); diff != "" {
		t.Errorf("repaired mismatch (-want +got):\n%s", diff)
	}
}

func TestRepairedNeverLowersReplicas(t *testing.T) {
	tests := []struct {
		name     string
		actual   int
		replicas int
		want     int
	}{
		{name: "asked for fewer keeps more", actual: threeReplicas, replicas: singleReplica, want: threeReplicas},
		{name: "asked for more raises", actual: singleReplica, replicas: threeReplicas, want: threeReplicas},
		{name: "equal stays", actual: threeReplicas, replicas: threeReplicas, want: threeReplicas},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := desiredConfig(tt.actual)
			if got := repaired(&actual, tt.replicas).Replicas; got != tt.want {
				t.Errorf("replicas = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestTheBucketRefusesTheReplicaCountsItsStreamsRefuse(t *testing.T) {
	tests := []struct {
		name    string
		args    int
		wantErr error
	}{
		{
			name: "the stream count",
			args: 3,
		},
		{
			name:    "an even count",
			args:    2,
			wantErr: natsjs.ErrInvalidTopology,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validReplicas(tt.args)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("validReplicas = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil && !errors.Is(err, ErrInvalidOptions) {
				t.Errorf("validReplicas = %v, want %v", err, ErrInvalidOptions)
			}
		})
	}
}
