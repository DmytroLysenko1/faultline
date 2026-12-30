package checkpoint

import (
	"errors"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

func nameOfTheProbe(t *testing.T) string {
	t.Helper()
	err := ProbeDir(filepath.Join(t.TempDir(), "absent"))
	refused, isPath := errors.AsType[*fs.PathError](err)
	if !isPath {
		t.Fatalf("ProbeDir of an absent dir = %v, want an error with the path of the probe", err)
	}
	return filepath.Base(refused.Path)
}

func TestOpenRemovesTheProbeOfAKilledProcess(t *testing.T) {
	dir := t.TempDir()
	filetest.WriteAt(t, filepath.Join(dir, nameOfTheProbe(t)), nil)

	if err := removeSpools(dir); err != nil {
		t.Fatalf("removeSpools: %v", err)
	}

	if diff := cmp.Diff([]string{}, spooled(t, dir), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("spool dir mismatch (-want +got):\n%s", diff)
	}
}
