package regularfile_test

import (
	"errors"
	"io/fs"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr/fielderrtest"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
)

const (
	fieldFile       fielderr.Name = "owner.File"
	notRegularMode                = " (d---------)"
	failedPath                    = "x"
	openOp                        = "open"
	errUnknownErrno syscall.Errno = 0xfff
)

func TestCheckAcceptsOnlyARegularFile(t *testing.T) {
	file := regularfiletest.Write(t, "file", []byte("x"))
	dir := filepath.Dir(file)
	dirLink := regularfiletest.Link(t, dir)
	missing := filepath.Join(dir, "missing")
	loop := filepath.Join(t.TempDir(), "loop")
	regularfiletest.LinkAt(t, loop, loop)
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
			args: regularfiletest.Link(t, file),
		},
		{
			name:    "a directory",
			args:    dir,
			want:    "stat " + dir + ": " + regularfile.ErrNotRegular.Error() + notRegularMode,
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a link to a directory",
			args:    dirLink,
			want:    "stat " + dirLink + ": " + regularfile.ErrNotRegular.Error() + notRegularMode,
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a missing file",
			args:    missing,
			want:    "stat " + missing + ": no such file or directory",
			wantErr: fs.ErrNotExist,
		},
		{
			name:    "a link that points at itself",
			args:    loop,
			want:    "stat " + loop + ": too many levels of symbolic links",
			wantErr: syscall.ELOOP,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := regularfile.Check(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Check = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, errorText(err)); diff != "" {
				t.Errorf("text (-want +got):\n%s", diff)
			}
		})
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestOnlyAPathTheOperatorCanFixIsAConfigRefusal(t *testing.T) {
	tests := []struct {
		name string
		args error
		want bool
	}{
		{
			name: "a missing file",
			args: syscall.ENOENT,
			want: true,
		},
		{
			name: "a file the process may not open",
			args: syscall.EACCES,
			want: true,
		},
		{
			name: "an operation the process is not permitted",
			args: syscall.EPERM,
			want: true,
		},
		{
			name: "an output that already exists",
			args: syscall.EEXIST,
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
			name: "a path longer than the system allows",
			args: syscall.ENAMETOOLONG,
			want: true,
		},
		{
			name: "a symlink loop",
			args: syscall.ELOOP,
			want: true,
		},
		{
			name: "a read-only mount",
			args: syscall.EROFS,
			want: true,
		},
		{
			name: "a failing device",
			args: syscall.EIO,
		},
		{
			name: "a process out of descriptors",
			args: syscall.EMFILE,
		},
		{
			name: "a system out of descriptors",
			args: syscall.ENFILE,
		},
		{
			name: "a system out of memory",
			args: syscall.ENOMEM,
		},
		{
			name: "a full device",
			args: syscall.ENOSPC,
		},
		{
			name: "an unknown failure",
			args: errUnknownErrno,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failed := &fs.PathError{
				Op:   openOp,
				Path: failedPath,
				Err:  tt.args,
			}

			refused := regularfile.OperatorRefusal(failed)
			fieldRefused := regularfile.FieldRefusal(fieldFile, failed)

			if !errors.Is(refused, tt.args) || !errors.Is(fieldRefused, tt.args) {
				t.Fatalf("OperatorRefusal = %v, FieldRefusal = %v, want %v kept", refused, fieldRefused, tt.args)
			}
			got := []any{
				errors.Is(refused, fielderr.ErrConfig),
				errors.Is(fieldRefused, fielderr.ErrConfig),
				fielderrtest.Render(fieldRefused),
			}
			want := []any{
				tt.want,
				tt.want,
				[]string{string(fieldFile) + ": " + failed.Error()},
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("config refusal and line (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnErrorOffAPathIsAConfigRefusal(t *testing.T) {
	errUnparsable := errors.New("no pem data")

	refused := regularfile.OperatorRefusal(errUnparsable)
	fieldRefused := regularfile.FieldRefusal(fieldFile, errUnparsable)

	got := []any{
		errors.Is(refused, fielderr.ErrConfig),
		errors.Is(fieldRefused, fielderr.ErrConfig),
		fielderrtest.Render(fieldRefused),
	}
	want := []any{
		true,
		true,
		[]string{string(fieldFile) + ": " + errUnparsable.Error()},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("config refusal and line (-want +got):\n%s", diff)
	}
}

func TestAFieldWithoutAnErrorIsNoRefusal(t *testing.T) {
	if err := regularfile.FieldRefusal(fieldFile, nil); err != nil {
		t.Errorf("FieldRefusal = %v, want nil", err)
	}
}
