package checkpoint_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/checkpoint"
)

func TestAShareOfTheHeapIsRoundedUpToAWholeByte(t *testing.T) {
	tests := []struct {
		Name  string
		Share checkpoint.PermilleOfHeap
		Heap  int64
		Want  int64
	}{
		{
			Name:  "no heap",
			Share: 784,
			Heap:  0,
			Want:  0,
		},
		{
			Name:  "a whole number of bytes",
			Share: 220,
			Heap:  5000,
			Want:  1100,
		},
		{
			Name:  "a part of a byte",
			Share: 292,
			Heap:  1001,
			Want:  293,
		},
		{
			Name:  "an image larger than its heap",
			Share: 1340,
			Heap:  2000,
			Want:  2680,
		},
	}
	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			if got := tt.Share.Of(tt.Heap); got != tt.Want {
				t.Errorf("%d permille of %d bytes = %d, want %d", tt.Share, tt.Heap, got, tt.Want)
			}
		})
	}
}
