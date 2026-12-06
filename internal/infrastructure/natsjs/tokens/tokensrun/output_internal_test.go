package tokensrun

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DmytroLysenko1/faultline/internal/domain/credential"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun/tokensruntest"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
)

const (
	testTenant    = "default"
	tokenEntropy  = 64
	tokenFileName = "token"
	ownerOnly     = fs.FileMode(0o600)
)

func testToken(t *testing.T) credential.IngestToken {
	t.Helper()
	token, _, err := credential.Generate(bytes.NewReader(make([]byte, tokenEntropy)), testTenant, time.Time{})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return token
}

func shownTestToken(t *testing.T) string {
	t.Helper()
	return credential.Reveal(testToken(t)) + "\n"
}

type stalledShow struct {
	Canceled    bool
	Nonblocking bool
}

func TestASignalEndsAStalledShowAndLeavesStdoutBlocking(t *testing.T) {
	tests := []struct {
		name string
		args func() ([]int, error)
		want stalledShow
	}{
		{
			name: "a pipe",
			args: tokensruntest.PipeDescriptors,
			want: stalledShow{
				Canceled: true,
			},
		},
		{
			name: "a socket",
			args: tokensruntest.SocketDescriptors,
			want: stalledShow{
				Canceled: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := tokensruntest.StalledOutput(t, tt.args)
			ctx, cancel := context.WithCancel(t.Context())
			token := shownTestToken(t)
			stdout := &tokensruntest.EnteredWriter{
				Writer:  output.Stdout,
				Entered: make(chan struct{}),
			}
			shown := make(chan error, 1)
			go func() {
				shown <- showOnStdout(ctx, stdout, token)
			}()

			<-stdout.Entered
			during := tokensruntest.Nonblocking(t, output.Writer)
			cancel()

			difftest.Assert(t, "the show and the stdout description", tt.want, stalledShow{
				Canceled:    errors.Is(awaitShow(t, output, shown), errCanceledShow),
				Nonblocking: during,
			})
		})
	}
}

func awaitShow(t *testing.T, output *tokensruntest.StalledStdout, shown <-chan error) error {
	t.Helper()
	select {
	case err := <-shown:
		return err
	case <-time.After(tokensruntest.CommandExitLimit):
		closeErr := output.CloseReader()
		limit := tokensruntest.CommandExitLimit
		t.Fatalf("the show kept writing %s after the signal: %v; close the reader: %v", limit, <-shown, closeErr)
	}
	return nil
}

func TestAShownTokenLeavesTheStdoutDescriptionBlocking(t *testing.T) {
	descriptors, err := tokensruntest.PipeDescriptors()
	if err != nil {
		t.Fatalf("Pipe: %v", err)
	}
	reader := tokensruntest.DescriptorFile(t, descriptors[0], "reader")
	writer := tokensruntest.DescriptorFile(t, descriptors[1], "stdout")
	piped := make(chan []byte, 1)
	go func() {
		read, err := io.ReadAll(reader)
		if err != nil {
			t.Errorf("read the pipe: %v", err)
		}
		piped <- read
	}()

	showErr := showOnStdout(t.Context(), writer, shownTestToken(t))
	after := tokensruntest.Nonblocking(t, descriptors[1])
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	read := <-piped
	if err := reader.Close(); err != nil {
		t.Fatalf("close reader: %v", err)
	}

	difftest.Assert(t, "the show, the description and the pipe", []any{true, false, shownTestToken(t)}, []any{
		showErr == nil,
		after,
		string(read),
	})
}

type tiedContext struct{}

func (tiedContext) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (tiedContext) Done() <-chan struct{} {
	return nil
}

func (tiedContext) Err() error {
	return context.Canceled
}

func (tiedContext) Value(any) any {
	return nil
}

type acceptingWriter struct {
	written []byte
}

func (w *acceptingWriter) Write(p []byte) (int, error) {
	w.written = append(w.written, p...)
	return len(p), nil
}

func TestASignalWinsATieWithAFinishedShow(t *testing.T) {
	stdout := &acceptingWriter{}

	showErr := showOnStdout(tiedContext{}, stdout, shownTestToken(t))

	difftest.Assert(t, "a canceled show and what was written", []any{true, true, shownTestToken(t)}, []any{
		errors.Is(showErr, errCanceledShow),
		errors.Is(showErr, context.Canceled),
		string(stdout.written),
	})
}

func TestACanceledCommandWritesNoTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), tokenFileName)
	out, err := openOutput(path, &Config{})
	if err != nil {
		t.Fatalf("openOutput: %v", err)
	}
	token := testToken(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	showErr := out.Show(ctx, token)
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	releaseErr := out.release()
	_, statErr := os.Stat(path)

	difftest.Assert(t, "a canceled show, the file before and after the release", []any{true, "", nil, true}, []any{
		errors.Is(showErr, errCanceledShow),
		string(written),
		releaseErr,
		errors.Is(statErr, fs.ErrNotExist),
	})
}

var errStdoutBroken = errors.New("stdout broken")

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) {
	return 0, errStdoutBroken
}

func TestABrokenStdoutFailsTheShowAsAWriteNotACancel(t *testing.T) {
	showErr := showOnStdout(t.Context(), brokenWriter{}, shownTestToken(t))

	difftest.Assert(t, "a failed show", []any{true, false}, []any{
		errors.Is(showErr, errStdoutBroken),
		errors.Is(showErr, errCanceledShow),
	})
}
