package partition

import (
	"errors"
	"io/fs"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
)

const (
	regularFileName = "not-a-directory"
	missingDirName  = "missing"
	loopingDirName  = "loop"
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
			args: func(t *testing.T) string {
				return regularfiletest.ReadOnlyDir(t)
			},
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: fs.ErrPermission,
		},
		{
			name: "a directory link that points at itself is refused as the checkpoint dir",
			args: func(t *testing.T) string {
				loop := filepath.Join(t.TempDir(), loopingDirName)
				regularfiletest.LinkAt(t, loop, loop)
				return loop
			},
			want: &fielderr.Error{
				Field: FieldCheckpointDir,
			},
			wantErr: syscall.ELOOP,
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
	return regularfiletest.Write(t, regularFileName, nil)
}

func TestACheckpointDirTheSystemFailsToProbeIsNamedButNotRefusedAsConfig(t *testing.T) {
	dir := t.TempDir()
	probe := func(dir string) error {
		return regularfiletest.SystemFailure("open", dir)
	}

	err := validateCheckpointDir(dir, probe)

	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("validateCheckpointDir = %v, want %v", err, syscall.EIO)
	}
	unmarked, named := errors.AsType[*fielderr.UnmarkedError](err)
	if !named {
		t.Fatalf("validateCheckpointDir = %v, want the failure named by its field", err)
	}
	got := []any{
		unmarked.Field,
		errors.Is(err, fielderr.ErrConfig),
	}
	if diff := cmp.Diff([]any{FieldCheckpointDir, false}, got); diff != "" {
		t.Errorf("field, config refusal (-want +got):\n%s", diff)
	}
}
