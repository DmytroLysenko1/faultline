package runner

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

const (
	argumentSeparator = " "
)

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
	return command.Run()
}

func programCommand(ctx context.Context, program string, arguments []string) *exec.Cmd {
	command := exec.CommandContext(ctx, program)
	command.Args = append(command.Args, arguments...)
	return command
}

func (c Command) failure(arguments []string, err error, output string) error {
	return fmt.Errorf("%s %s: %w: %s", c.Program, strings.Join(arguments, argumentSeparator), err, strings.TrimSpace(output))
}
