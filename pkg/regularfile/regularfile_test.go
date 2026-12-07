package regularfile_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
)

const fieldFile fielderr.Name = "owner.File"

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

func TestOnlyAnOperatorMistakeIsAConfigRefusal(t *testing.T) {
	tests := []struct {
		name string
		args error
		want bool
	}{
		{
			name: "a missing file",
			args: fs.ErrNotExist,
			want: true,
		},
		{
			name: "a file the process may not open",
			args: fs.ErrPermission,
			want: true,
		},
		{
			name: "an output that already exists",
			args: fs.ErrExist,
			want: true,
		},
		{
			name: "a path that is no regular file",
			args: regularfile.ErrNotRegular,
			want: true,
		},
		{
			name: "a directory path through a file",
			args: syscall.ENOTDIR,
			want: true,
		},
		{
			name: "a failing device",
			args: syscall.EIO,
		},
		{
			name: "a symlink loop",
			args: syscall.ELOOP,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := regularfile.OperatorRefusal(&fs.PathError{
				Op:   "open",
				Path: "x",
				Err:  tt.args,
			})

			if !errors.Is(err, tt.args) {
				t.Fatalf("OperatorRefusal = %v, want %v kept", err, tt.args)
			}
			if diff := cmp.Diff(tt.want, errors.Is(err, fielderr.ErrConfig)); diff != "" {
				t.Errorf("config refusal (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAFieldRefusalIsMarkedUnlessTheSystemFailedOnThePath(t *testing.T) {
	errUnparsable := errors.New("no pem data")
	tests := []struct {
		name string
		args error
		want bool
	}{
		{
			name: "a missing path",
			args: &fs.PathError{
				Op:   "open",
				Path: "x",
				Err:  fs.ErrNotExist,
			},
			want: true,
		},
		{
			name: "a device that fails on the path",
			args: &fs.PathError{
				Op:   "read",
				Path: "x",
				Err:  syscall.EIO,
			},
		},
		{
			name: "contents that do not parse",
			args: errUnparsable,
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := regularfile.FieldRefusal(fieldFile, tt.args)

			if !errors.Is(err, tt.args) {
				t.Fatalf("FieldRefusal = %v, want %v kept", err, tt.args)
			}
			got := []any{
				errors.Is(err, fielderr.ErrConfig),
				fielderrtest.Render(err),
			}
			want := []any{
				tt.want,
				[]string{string(fieldFile) + ": " + tt.args.Error()},
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("config refusal and line (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAPathTheSystemCannotResolveIsNoConfigRefusal(t *testing.T) {
	loop := filepath.Join(t.TempDir(), "loop")
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	err := regularfile.Check(loop)

	if !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("Check = %v, want %v", err, syscall.ELOOP)
	}
	if errors.Is(err, fielderr.ErrConfig) {
		t.Errorf("Check = %v, want no config refusal", err)
	}
}
