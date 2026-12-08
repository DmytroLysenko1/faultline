package checkpoint_test

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
)

func TestAChunkMessageCarriesTheChunkAndTheHeaderBudget(t *testing.T) {
	if got := checkpoint.ChunkMessageBytes(); got != 2_101_248 {
		t.Errorf("chunk message bytes = %d, want 2,101,248", got)
	}
}
