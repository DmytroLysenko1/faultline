package tokenscli

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/cliusage"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

type failingFile struct {
	file     *os.File
	failing  string
	failures error
}

func (f *failingFile) Write(p []byte) (int, error) {
	if f.failing == "write" {
		return 0, f.failures
	}
	return f.file.Write(p)
}

func (f *failingFile) Sync() error {
	if f.failing == "sync" {
		return f.failures
	}
	return f.file.Sync()
}

func (f *failingFile) Close() error {
	closed := f.file.Close()
	if f.failing == "close" {
		return f.failures
	}
	return closed
}

func TestAFailedShowLeavesNoTokenFile(t *testing.T) {
	errDisk := errors.New("disk failed")
	tests := []struct {
		name    string
		args    string
		wantErr error
	}{
		{
			name:    "a failed write",
			args:    "write",
			wantErr: errDisk,
		},
		{
			name:    "a failed sync",
			args:    "sync",
			wantErr: errDisk,
		},
		{
			name:    "a failed close",
			args:    "close",
			wantErr: errDisk,
		},
		{
			name:    "a failed sync of the directory",
			args:    "directory",
			wantErr: errDisk,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tokenFileName)
			out, err := openOutput(path, &Config{})
			if err != nil {
				t.Fatalf("openOutput: %v", err)
			}
			out.file = &failingFile{
				file:     out.file.(*os.File),
				failing:  tt.args,
				failures: errDisk,
			}
			out.syncDir = func(directory string) error {
				if tt.args == "directory" {
					return errDisk
				}
				return syncDirectory(directory)
			}
			token := testToken(t)

			showErr := out.Show(t.Context(), token)

			_, statErr := os.Stat(path)
			if !errors.Is(showErr, tt.wantErr) || !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("Show = %v, file %v; want %v and no file", showErr, statErr, tt.wantErr)
			}
		})
	}
}

func TestAFailedWriteNamesTheTokenFileOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err = writeDurably(file, "token")

	if !errors.Is(err, os.ErrClosed) || strings.Count(err.Error(), path) != 1 {
		t.Errorf("writeDurably = %v, want os.ErrClosed with %s named once", err, path)
	}
}

func TestAnOutputFileIsRefusedAsConfigOnlyWhenTheOperatorCanFixIt(t *testing.T) {
	tests := []struct {
		name    string
		args    func(t *testing.T, directory string) string
		want    func(path string) string
		wantErr error
	}{
		{
			name: "an existing file is the operator's to remove",
			args: func(t *testing.T, directory string) string {
				return filepath.Join(directory, tokenFileName)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": file exists; remove " + path + " if it is empty"
			},
			wantErr: fs.ErrExist,
		},
		{
			name: "a missing directory is the operator's to create",
			args: func(t *testing.T, directory string) string {
				return filepath.Join(directory, "missing", tokenFileName)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": no such file or directory"
			},
			wantErr: fs.ErrNotExist,
		},
		{
			name: "a directory the process may not write is the operator's to open",
			args: func(t *testing.T, directory string) string {
				return filepath.Join(filetest.ReadOnlyDir(t), tokenFileName)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": permission denied"
			},
			wantErr: fs.ErrPermission,
		},
		{
			name: "a path through a file is the operator's to fix",
			args: func(t *testing.T, directory string) string {
				return filepath.Join(directory, tokenFileName, tokenFileName)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": not a directory"
			},
			wantErr: syscall.ENOTDIR,
		},
		{
			name: "a directory link that points at itself is the operator's to fix",
			args: func(t *testing.T, directory string) string {
				return filepath.Join(filetest.Loop(t), tokenFileName)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": too many levels of symbolic links"
			},
			wantErr: syscall.ELOOP,
		},
		{
			name: "a name longer than the system allows is the operator's to shorten",
			args: func(t *testing.T, directory string) string {
				return filetest.TooLongName(t)
			},
			want: func(path string) string {
				return "create the token file: open " + path + ": file name too long"
			},
			wantErr: syscall.ENAMETOOLONG,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			existing := filetest.Write(t, tokenFileName, []byte("kept\n"))
			path := tt.args(t, filepath.Dir(existing))

			out, err := openOutput(path, &Config{})

			kept, readErr := os.ReadFile(existing)
			if readErr != nil {
				t.Fatalf("ReadFile: %v", readErr)
			}
			difftest.Assert(t, "no output, the error, the line, the exit code, the existing file", []any{
				true,
				true,
				tt.want(path),
				rolestack.ExitConfig,
				"kept\n",
			}, []any{
				out == nil,
				errors.Is(err, tt.wantErr),
				difftest.ErrText(err),
				rolestack.RefusalCode(err),
				string(kept),
			})
		})
	}
}

func TestAnOutputFileTheSystemFailsToCreateIsARuntimeFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	create := func(path string) (tokenFile, error) {
		return nil, filetest.SystemFailure(filetest.OpenOp, path)
	}

	out, err := createOutput(path, &Config{}, create)

	difftest.Assert(t, "no output, the error, the line, the exit code", []any{
		true,
		true,
		filetest.SystemFailure(filetest.OpenOp, path).Error(),
		rolestack.ExitFailure,
	}, []any{
		out == nil,
		errors.Is(err, syscall.EIO),
		difftest.ErrText(err),
		rolestack.RefusalCode(err),
	})
}

func TestACanceledCommandShowsNothing(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("Pipe: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	token := testToken(t)
	out := &output{
		config: &Config{
			Stdout: writer,
		},
	}

	showErr := out.Show(ctx, token)
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	piped, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read the pipe: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close reader: %v", err)
	}

	difftest.Assert(t, "a canceled show and the pipe", []any{true, ""}, []any{
		errors.Is(showErr, context.Canceled),
		string(piped),
	})
}

func TestParseRefusesAMissingOrUnknownAction(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr error
	}{
		{
			name:    "no action",
			wantErr: cliusage.Error(Usage()),
		},
		{
			name:    "an unknown action",
			args:    []string{"rotate"},
			wantErr: cliusage.Error(Usage()),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse(tt.args, &Env{})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Parse = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestTheActionNamesFollowTheActionList(t *testing.T) {
	difftest.Assert(t, "action names", "init|issue|revoke|list", ActionNames())
}

func TestAShowIntoAFileStoresTheTokenAndNothingElse(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	out, err := openOutput(path, &Config{})
	if err != nil {
		t.Fatalf("openOutput: %v", err)
	}
	token := testToken(t)

	showErr := out.Show(t.Context(), token)
	releaseErr := out.release()

	stored, readErr := os.ReadFile(path)
	got := []string{
		difftest.ErrText(errors.Join(showErr, releaseErr, readErr)),
		string(stored),
	}
	want := []string{
		"",
		credential.Reveal(token) + "\n",
	}
	difftest.Assert(t, "stored token", want, got)
}
