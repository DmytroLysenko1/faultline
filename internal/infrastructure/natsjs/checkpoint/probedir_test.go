package checkpoint_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/checkpoint"
)

func TestProbeDirLeavesAWritableDirEmpty(t *testing.T) {
	dir := t.TempDir()
	if err := checkpoint.ProbeDir(dir); err != nil {
		t.Fatalf("ProbeDir = %v, want nil", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if diff := cmp.Diff([]fs.DirEntry(nil), entries, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("probe left files (-want +got):\n%s", diff)
	}
}

func TestProbeDirRefusesADirItCannotWrite(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	err := checkpoint.ProbeDir(missing)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ProbeDir = %v, want %v", err, fs.ErrNotExist)
	}
	if want := "probe write: open " + missing; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("ProbeDir = %q, want prefix %q", err, want)
	}
}
