package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const (
	argumentSeparator = " "
	pipeGrace         = 5 * time.Second
)

type Main func(ctx context.Context, arguments []string, stdout, stderr io.Writer) int

func Interruptible(run Main) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop)
	return run(ctx, os.Args[1:], os.Stdout, os.Stderr)
}

type Command struct {
	Program string
	Dir     string
	Input   string
	Timeout time.Duration
}

func (c Command) Output(ctx context.Context, arguments ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	err := c.run(ctx, arguments, &stdout, &stderr)
	if err != nil {
		return nil, c.failure(arguments, err, stderr.String())
	}
	return stdout.Bytes(), nil
}

func (c Command) Combined(ctx context.Context, arguments ...string) ([]byte, error) {
	var output bytes.Buffer
	err := c.run(ctx, arguments, &output, &output)
	if err != nil {
		return output.Bytes(), c.failure(arguments, err, output.String())
	}
	return output.Bytes(), nil
}

func (c Command) run(ctx context.Context, arguments []string, stdout, stderr *bytes.Buffer) error {
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	command := programCommand(ctx, c.Program, arguments)
	command.Dir = c.Dir
	command.Stdin = strings.NewReader(c.Input)
	command.Stdout = stdout
	command.Stderr = stderr
	return failureOf(ctx, command.Run())
}

func failureOf(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%w: %s", context.Cause(ctx), err.Error())
	}
	return err
}

func programCommand(ctx context.Context, program string, arguments []string) *exec.Cmd {
	command := exec.CommandContext(ctx, program)
	command.Args = append(command.Args, arguments...)
	command.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
	command.Cancel = func() error {
		return killGroup(command.Process.Pid)
	}
	command.WaitDelay = pipeGrace
	return command
}

func killGroup(leader int) error {
	err := syscall.Kill(-leader, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

func (c Command) failure(arguments []string, err error, output string) error {
	return fmt.Errorf("%s %s: %w: %s", c.Program, strings.Join(arguments, argumentSeparator), err, strings.TrimSpace(output))
}
