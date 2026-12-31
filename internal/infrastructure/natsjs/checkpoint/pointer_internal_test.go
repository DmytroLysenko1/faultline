package checkpoint

import (
	"errors"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func pointedObject() *objectRef {
	return &objectRef{
		Name:     "7-42",
		NUID:     "N",
		Digest:   corruptDigest(),
		Size:     9,
		Position: 42,
	}
}

func oversizedObject() *objectRef {
	object := pointedObject()
	object.Size = testMaxBytes + 1
	return object
}

func namelessObject() *objectRef {
	object := pointedObject()
	object.NUID = ""
	return object
}

func TestAnUnusablePointerNamesItsOwnCause(t *testing.T) {
	tests := []struct {
		name    string
		args    pointerValue
		want    string
		wantErr error
	}{
		{
			name: "the current checkpoint is broken",
			args: pointerValue{
				Version: pointerVersion,
				Current: namelessObject(),
			},
			want:    `checkpoint object or pointer corrupt: pointer object "7-42" of 9 bytes, nuid ""`,
			wantErr: errCorrupt,
		},
		{
			name: "only the previous checkpoint is broken",
			args: pointerValue{
				Version:  pointerVersion,
				Current:  pointedObject(),
				Previous: namelessObject(),
			},
			want: "only the previous checkpoint of the pointer is broken: " +
				`checkpoint object or pointer corrupt: pointer object "7-42" of 9 bytes, nuid ""`,
			wantErr: errPreviousBroken,
		},
		{
			name: "the current checkpoint is above the size limit",
			args: pointerValue{
				Version: pointerVersion,
				Current: oversizedObject(),
			},
			want: "checkpoint object is larger than the current limits allow: " +
				`object "7-42" has 41943041 bytes, the limit is 41943040`,
			wantErr: processing.ErrCheckpointAboveLimits,
		},
		{
			name: "the previous checkpoint is above the size limit",
			args: pointerValue{
				Version:  pointerVersion,
				Current:  pointedObject(),
				Previous: oversizedObject(),
			},
			want: "checkpoint object is larger than the current limits allow: " +
				`object "7-42" has 41943041 bytes, the limit is 41943040`,
			wantErr: processing.ErrCheckpointAboveLimits,
		},
		{
			name: "a newer image wrote the pointer",
			args: pointerValue{
				Version: pointerVersion + 1,
				Current: pointedObject(),
			},
			want:    "checkpoint was written by a newer image: pointer version 2, want 1",
			wantErr: topology.ErrCheckpointNewer,
		},
		{
			name: "a pointer without a version",
			args: pointerValue{
				Current: pointedObject(),
			},
			want:    "checkpoint object or pointer corrupt: pointer version 0, want 1",
			wantErr: errCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := encodePointer(&tt.args)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}

			_, err = decodePointer(data, 1, testMaxBytes)

			difftest.Assert(t, "cause", tt.want, difftest.ErrText(err))
			if !errors.Is(err, tt.wantErr) || !unusable(err) {
				t.Errorf("decode = %v, want %v and a pointer the operator may discard", err, tt.wantErr)
			}
		})
	}
}
