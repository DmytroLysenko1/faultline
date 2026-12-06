package partition

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	regularFileName = "not-a-directory"
	ownerReadWrite  = os.FileMode(0o600)
)

type probeWant struct {
	Refused bool
	Field   fielderr.Name
}

func TestACheckpointDirIsRefusedUnderItsOwnFieldOnlyWhenItCannotBeWritten(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) string
		want probeWant
	}{
		{
			name: "a writable directory passes",
			args: func(t *testing.T) string {
				return t.TempDir()
			},
			want: probeWant{},
		},
		{
			name: "a path below a regular file is refused as the checkpoint dir",
			args: func(t *testing.T) string {
				file := filepath.Join(t.TempDir(), regularFileName)
				if err := os.WriteFile(file, nil, ownerReadWrite); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				return filepath.Join(file, "checkpoints")
			},
			want: probeWant{
				Refused: true,
				Field:   FieldCheckpointDir,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := &Options{
				CheckpointDir: tt.args(t),
			}

			err := options.ProbeCheckpointDir()

			got := probeWant{
				Refused: err != nil,
			}
			if refusal, ok := errors.AsType[*fielderr.Error](err); ok {
				got.Field = refusal.Field
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("probe (-want +got):\n%s", diff)
			}
		})
	}
}
