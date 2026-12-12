package runner_test

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx/gitxtest"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	commandTimeout  = time.Minute
	interruptedExit = 3
)

type args struct {
	input     string
	arguments []string
}

type want struct {
	output  string
	message string
	exit    int
}

func run(t *testing.T, given args) want {
	t.Helper()
	repo := gitxtest.Init(t)
	git := runner.Command{
		Program: "git",
		Dir:     repo,
		Input:   given.input,
		Timeout: commandTimeout,
	}
	output, err := git.Output(t.Context(), given.arguments...)
	if err == nil {
		return want{
			output: string(output),
		}
	}
	exitError, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("err = %v, want an *exec.ExitError in the chain", err)
	}
	return want{
		message: err.Error(),
		exit:    exitError.ExitCode(),
	}
}

func TestOutputRunsTheProgramInItsDirWithTheInputOnStdin(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "stdin reaches git and stdout comes back",
			args: args{
				input:     "faultline\n",
				arguments: []string{"hash-object", "--stdin"},
			},
			want: want{
				output: "b819bb8821e79a3da54792d7e9ac7c344c8da7ef\n",
			},
		},
		{
			name: "the command runs inside the repository",
			args: args{
				arguments: []string{"rev-parse", "--show-prefix"},
			},
			want: want{
				output: "\n",
			},
		},
		{
			name: "a failing command names its arguments, the exit and the trimmed stderr",
			args: args{
				arguments: []string{"rev-parse", "--verify", "-q", "nowhere^{commit}"},
			},
			want: want{
				message: "git rev-parse --verify -q nowhere^{commit}: exit status 1: ",
				exit:    1,
			},
		},
		{
			name: "stderr of the failure is part of the message",
			args: args{
				arguments: []string{"cat-file", "-p", "nowhere"},
			},
			want: want{
				message: "git cat-file -p nowhere: exit status 128: fatal: Not a valid object name nowhere",
				exit:    128,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, run(t, tt.args), cmp.AllowUnexported(want{})); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestACancelledContextStopsTheProgram(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	git := runner.Command{
		Program: "git",
		Dir:     t.TempDir(),
		Timeout: commandTimeout,
	}
	if _, err := git.Output(ctx, "version"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled in the chain", err)
	}
}

func TestTheTimeoutStopsTheProgram(t *testing.T) {
	sleeper := runner.Command{
		Program: "sleep",
		Timeout: time.Nanosecond,
	}
	_, err := sleeper.Output(t.Context(), "60")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded in the chain", err)
	}
}

func TestACancelKillsTheGrandchildrenOfTheProgram(t *testing.T) {
	held := filetest.Fifo(t, "held")
	ctx, cancel := context.WithCancelCause(t.Context())
	shell := runner.Command{
		Program: "sh",
		Timeout: commandTimeout,
	}
	var err error
	var finished sync.WaitGroup
	finished.Go(func() {
		_, err = shell.Output(ctx, "-c", `sleep 86400 >"$0" & wait`, held)
	})
	reader, openErr := os.Open(held)
	if openErr != nil {
		t.Fatal(openErr)
	}
	cancel(context.DeadlineExceeded)
	finished.Wait()
	_, readErr := io.ReadAll(reader)
	if closeErr := reader.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if readErr != nil {
		t.Fatalf("read the grandchild's fifo to EOF: %v", readErr)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded in the chain", err)
	}
	if _, exited := errors.AsType[*exec.ExitError](err); exited {
		t.Fatalf("err = %v, want no *exec.ExitError in the chain of a run its deadline ended", err)
	}
}

func TestInterruptibleEndsTheContextOnSigterm(t *testing.T) {
	exit := runner.Interruptible(func(ctx context.Context, _ []string, _, _ io.Writer) int {
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		<-ctx.Done()
		return interruptedExit
	})
	if exit != interruptedExit {
		t.Fatalf("exit = %d, want %d", exit, interruptedExit)
	}
}

func TestCombinedKeepsStdoutAndStderrOfAFailure(t *testing.T) {
	shell := runner.Command{
		Program: "sh",
		Timeout: commandTimeout,
	}
	output, err := shell.Combined(t.Context(), "-c", "echo out; echo err >&2; exit 3")
	exitError, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("err = %v, want an *exec.ExitError in the chain", err)
	}
	got := want{
		output:  string(output),
		message: err.Error(),
		exit:    exitError.ExitCode(),
	}
	expected := want{
		output:  "out\nerr\n",
		message: "sh -c echo out; echo err >&2; exit 3: exit status 3: out\nerr",
		exit:    3,
	}
	if diff := cmp.Diff(expected, got, cmp.AllowUnexported(want{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}
