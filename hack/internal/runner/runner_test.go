package runner_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx/gitxtest"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/waittest"
)

const (
	commandTimeout     = time.Minute
	interruptedExit    = 3
	secondSignalRole   = "RUNNER_SECOND_SIGNAL_CHILD"
	secondSignalTest   = "-test.run=^TestASecondSignalKillsTheTool$"
	secondSignalWithin = 10 * time.Second
	secondSignalPause  = time.Millisecond
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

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
		_, err = shell.Output(ctx, "-c", `sh -c 'echo $$ >&3; exec sleep 86400' 3>"$0" & wait`, held)
	})
	reader, grandchild := openGrandchild(t, held)
	cancel(context.DeadlineExceeded)
	finished.Wait()
	if alive := writerAlive(t, reader); alive {
		t.Fatalf("grandchild %d still holds its fifo after Output returned, want the whole group killed", grandchild)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded in the chain", err)
	}
	if _, exited := errors.AsType[*exec.ExitError](err); exited {
		t.Fatalf("err = %v, want no *exec.ExitError in the chain of a run its deadline ended", err)
	}
}

func openGrandchild(t *testing.T, held string) (*os.File, int) {
	t.Helper()
	reader, err := os.Open(held)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := reader.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	line, err := bufio.NewReader(reader).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	grandchild, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if killErr := syscall.Kill(grandchild, syscall.SIGKILL); killErr != nil && !errors.Is(killErr, syscall.ESRCH) {
			t.Error(killErr)
		}
	})
	return reader, grandchild
}

func writerAlive(t *testing.T, reader *os.File) bool {
	t.Helper()
	raw, err := reader.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var count int
	var readErr error
	err = raw.Read(func(descriptor uintptr) bool {
		if readErr = syscall.SetNonblock(int(descriptor), true); readErr != nil {
			return true
		}
		count, readErr = syscall.Read(int(descriptor), make([]byte, 1))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	if errors.Is(readErr, syscall.EAGAIN) {
		return true
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
	return count > 0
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

func TestASecondSignalKillsTheTool(t *testing.T) {
	if os.Getenv(secondSignalRole) != "" {
		os.Exit(runner.Interruptible(interruptTwice(t)))
	}
	child := exec.CommandContext(t.Context(), os.Args[0], secondSignalTest)
	child.Env = append(os.Environ(), secondSignalRole+"=1")
	output, err := child.CombinedOutput()
	exitError, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("err = %v, want the child killed by the second SIGINT\n%s", err, output)
	}
	status, ok := exitError.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGINT {
		t.Fatalf("child ended with %v, want killed by SIGINT\n%s", exitError, output)
	}
}

func interruptTwice(t *testing.T) runner.Main {
	return func(ctx context.Context, _ []string, _, _ io.Writer) int {
		interruptSelf(t)
		<-ctx.Done()
		waittest.EventuallyEvery(t, "the second SIGINT killed the tool", secondSignalWithin, secondSignalPause,
			func() bool {
				interruptSelf(t)
				return false
			})
		return 0
	}
}

func interruptSelf(t *testing.T) {
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatalf("send SIGINT to self: %v", err)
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
