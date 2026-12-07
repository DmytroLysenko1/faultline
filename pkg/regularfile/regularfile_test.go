package regularfile_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
)

const (
	fileMode       = 0o600
	notRegularText = "not a regular file (d---------)"
)

func TestCheckAcceptsOnlyARegularFile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), fileMode); err != nil {
		t.Fatalf("write: %v", err)
	}
	tests := []struct {
		name    string
		args    string
		want    string
		wantErr error
	}{
		{
			name: "a regular file",
			args: file,
		},
		{
			name: "a link to a regular file",
			args: linkTo(t, file),
		},
		{
			name:    "a directory",
			args:    dir,
			want:    notRegularText,
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a link to a directory",
			args:    linkTo(t, dir),
			want:    notRegularText,
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a missing file",
			args:    filepath.Join(dir, "missing"),
			wantErr: fs.ErrNotExist,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := regularfile.Check(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Check = %v, want %v", err, tt.wantErr)
			}
			if refused := err != nil; errors.Is(err, fielderr.ErrConfig) != refused {
				t.Errorf("Check = %v, want a config refusal exactly when the path is refused", err)
			}
			got := ""
			if errors.Is(err, regularfile.ErrNotRegular) {
				got = err.Error()
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("text (-want +got):\n%s", diff)
			}
		})
	}
}

func linkTo(t *testing.T, target string) string {
	t.Helper()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	return link
}
