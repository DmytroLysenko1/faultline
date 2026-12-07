package tokenscli

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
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

const (
	lockedDirectory   = "locked"
	loopingDirectory  = "loop"
	readOnlyDirectory = 0o500
)

func TestAnOutputFileIsRefusedAsConfigOnlyWhenTheOperatorCanFixIt(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    func(path string) string
		wantErr error
		code    rolestack.ExitCode
	}{
		{
			name: "an existing file is the operator's to remove",
			args: tokenFileName,
			want: func(path string) string {
				return "create " + path + ": open " + path + ": file exists; remove " + path + " if it is empty"
			},
			wantErr: fs.ErrExist,
			code:    rolestack.ExitConfig,
		},
		{
			name: "a missing directory is the operator's to create",
			args: filepath.Join("missing", tokenFileName),
			want: func(path string) string {
				return "create " + path + ": open " + path + ": no such file or directory"
			},
			wantErr: fs.ErrNotExist,
			code:    rolestack.ExitConfig,
		},
		{
			name: "a directory the process may not write is the operator's to open",
			args: filepath.Join(lockedDirectory, tokenFileName),
			want: func(path string) string {
				return "create " + path + ": open " + path + ": permission denied"
			},
			wantErr: fs.ErrPermission,
			code:    rolestack.ExitConfig,
		},
		{
			name: "a path through a file is the operator's to fix",
			args: filepath.Join(tokenFileName, tokenFileName),
			want: func(path string) string {
				return "create " + path + ": open " + path + ": not a directory"
			},
			wantErr: syscall.ENOTDIR,
			code:    rolestack.ExitConfig,
		},
		{
			name: "a directory the system cannot resolve is a runtime failure",
			args: filepath.Join(loopingDirectory, tokenFileName),
			want: func(path string) string {
				return "create " + path + ": open " + path + ": too many levels of symbolic links"
			},
			wantErr: syscall.ELOOP,
			code:    rolestack.ExitFailure,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			existing := filepath.Join(directory, tokenFileName)
			if err := os.WriteFile(existing, []byte("kept\n"), ownerOnly); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if err := os.Mkdir(filepath.Join(directory, lockedDirectory), readOnlyDirectory); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			loop := filepath.Join(directory, loopingDirectory)
			if err := os.Symlink(loop, loop); err != nil {
				t.Fatalf("Symlink: %v", err)
			}
			path := filepath.Join(directory, tt.args)

			out, err := openOutput(path, &Config{})

			kept, readErr := os.ReadFile(existing)
			if readErr != nil {
				t.Fatalf("ReadFile: %v", readErr)
			}
			difftest.Assert(t, "no output, the error, the line, the exit code, the existing file", []any{
				true,
				true,
				tt.want(path),
				tt.code,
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
			wantErr: errUsage,
		},
		{
			name:    "an unknown action",
			args:    []string{"rotate"},
			wantErr: errUsage,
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
