package tokensrun

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/application/tokenadmin"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens"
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

func TestAnOutputFileRefusesAnExistingFileOrAMissingDirectory(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    bool
		wantErr error
	}{
		{
			name:    "an existing file",
			args:    tokenFileName,
			want:    true,
			wantErr: fs.ErrExist,
		},
		{
			name:    "a missing directory",
			args:    filepath.Join("missing", tokenFileName),
			want:    false,
			wantErr: fs.ErrNotExist,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			existing := filepath.Join(directory, tokenFileName)
			if err := os.WriteFile(existing, []byte("kept\n"), ownerOnly); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			path := filepath.Join(directory, tt.args)

			out, err := openOutput(path, &Config{})

			kept, readErr := os.ReadFile(existing)
			if readErr != nil {
				t.Fatalf("ReadFile: %v", readErr)
			}
			difftest.Assert(t, "no output, the error, the hint, the existing file", []any{true, true, tt.want, "kept\n"}, []any{
				out == nil,
				errors.Is(err, tt.wantErr),
				strings.HasSuffix(err.Error(), "\nremove "+path+" if it is empty"),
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

func TestEveryTokenFailureNamesItsNextStep(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a token that may be live",
			args: &tokenadmin.LiveTokenError{
				ID:  "announced12",
				Err: tokenadmin.ErrLiveTokenNotShown,
			},
			want: "faultline tokens: issued ingest token was not shown and may be live\n" +
				"the token may be live: run faultline tokens revoke announced12, then faultline tokens list",
		},
		{
			name: "a missing bucket",
			args: tokens.ErrBucketMissing,
			want: "faultline tokens: token bucket missing\nrun faultline tokens init to create the token bucket",
		},
		{
			name: "a bucket that needs recreating",
			args: tokens.ErrNeedsRecreate,
			want: "faultline tokens: token bucket drift cannot be fixed in place\n" +
				"follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "an irreversible bucket",
			args: tokens.ErrIrreversible,
			want: "faultline tokens: token bucket denies purge or is sealed\n" +
				"follow the runbook Tokens / recreate the bucket",
		},
		{
			name: "a drifted bucket",
			args: tokens.ErrBucketDrift,
			want: "faultline tokens: token bucket configuration drifted\n" + tokens.Hint(tokens.ErrBucketDrift),
		},
		{
			name: "an unknown id",
			args: tokenadmin.ErrUnknownToken,
			want: "faultline tokens: unknown or already revoked ingest token id\ncheck faultline tokens list",
		},
		{
			name: "anything else",
			args: tokenadmin.ErrStoreUnavailable,
			want: "faultline tokens: ingest token store unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, err := refusal(t.Context(), tt.args, "")

			difftest.Assert(t, "code, the cause and the report", []any{rolestack.ExitFailure, true, tt.want}, []any{
				code,
				errors.Is(err, tt.args),
				err.Error(),
			})
		})
	}
}

func TestARefusalWithANATSHintAndATokensHintShowsTheNATSHint(t *testing.T) {
	code, err := refusal(t.Context(), errors.Join(natsjs.ErrPayloadLimit, tokens.ErrBucketMissing), "")

	difftest.Assert(t, "code and report", []any{
		rolestack.ExitConfig,
		"faultline tokens: nats max_payload is below the journal record limit\ntoken bucket missing\n" +
			"raise max_payload on the NATS server to the need the error names",
	}, []any{
		code,
		err.Error(),
	})
}

type closedConn struct {
	err error
}

func (c closedConn) Close(context.Context) error {
	return c.err
}

func TestAFailedCloseOnlyAddsANote(t *testing.T) {
	tests := []struct {
		name string
		args error
		want string
	}{
		{
			name: "a closed connection",
			want: "",
		},
		{
			name: "a close past its budget",
			args: context.DeadlineExceeded,
			want: "close the NATS connection: context deadline exceeded\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer

			err := closeConn(t.Context(), closedConn{
				err: tt.args,
			}, &output{
				config: &Config{
					Stderr: &stderr,
				},
			})

			difftest.Assert(t, "error and stderr", []any{nil, tt.want}, []any{err, stderr.String()})
		})
	}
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
