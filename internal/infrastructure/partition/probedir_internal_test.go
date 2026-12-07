package partition

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

const (
	regularFileName = "not-a-directory"
	missingDirName  = "missing"
	ownerReadWrite  = os.FileMode(0o600)
	ownerReadOnly   = os.FileMode(0o500)
	ownerAll        = os.FileMode(0o700)
)

func TestTheLayerRefusesACheckpointDirUnderItsOwnFieldWhenItIsUnsetOrCannotBeWritten(t *testing.T) {
	tests := []struct {
		name    string
		args    func(t *testing.T) string
		want    *fielderr.Error
		wantErr error
	}{
		{
			name: "a writable directory passes",
			args: func(t *testing.T) string {
				return t.TempDir()
			},
		},
		{
			name: "an unset directory is required",
			args: func(_ *testing.T) string {
				return ""
			},
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: fielderr.ErrRequired,
		},
		{
			name: "a path below a regular file is refused as the checkpoint dir",
			args: func(t *testing.T) string {
				return filepath.Join(regularFile(t), "checkpoints")
			},
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: syscall.ENOTDIR,
		},
		{
			name: "a path that is itself a regular file is refused as the checkpoint dir",
			args: regularFile,
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: syscall.ENOTDIR,
		},
		{
			name: "a missing directory is refused as the checkpoint dir",
			args: func(t *testing.T) string {
				return filepath.Join(t.TempDir(), missingDirName)
			},
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: fs.ErrNotExist,
		},
		{
			name: "a read-only directory is refused as the checkpoint dir",
			args: readOnlyDir,
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: fs.ErrPermission,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := testConfig(t)
			config.Options.IdleAfter = config.Options.Limits.EarlyFirePeriod
			config.Options.CheckpointDir = tt.args(t)

			_, err := ObservedLayer(config, nil, nil, nil)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("ObservedLayer = %v, want %v", err, tt.wantErr)
			}
			got, _ := errors.AsType[*fielderr.Error](err)
			if diff := cmp.Diff(tt.want, got, cmpopts.IgnoreFields(fielderr.Error{}, "Err")); diff != "" {
				t.Errorf("field error (-want +got):\n%s", diff)
			}
		})
	}
}

func regularFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), regularFileName)
	if err := os.WriteFile(file, nil, ownerReadWrite); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return file
}

func readOnlyDir(t *testing.T) string {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, ownerReadOnly); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dir, ownerAll); err != nil {
			t.Errorf("Chmod back: %v", err)
		}
	})
	return dir
}

func TestACheckpointDirTheSystemCannotResolveIsNamedButNotRefusedAsConfig(t *testing.T) {
	loop := filepath.Join(t.TempDir(), missingDirName)
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	config := testConfig(t)
	config.Options.IdleAfter = config.Options.Limits.EarlyFirePeriod
	config.Options.CheckpointDir = loop

	_, err := ObservedLayer(config, nil, nil, nil)

	if !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("ObservedLayer = %v, want %v", err, syscall.ELOOP)
	}
	unmarked, named := errors.AsType[*fielderr.UnmarkedError](err)
	if !named {
		t.Fatalf("ObservedLayer = %v, want the failure named by its field", err)
	}
	got := []any{
		unmarked.Field,
		errors.Is(err, fielderr.ErrConfig),
	}
	if diff := cmp.Diff([]any{FieldCheckpointDir, false}, got); diff != "" {
		t.Errorf("field, config refusal (-want +got):\n%s", diff)
	}
}
