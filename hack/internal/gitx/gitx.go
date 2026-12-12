package gitx

import (
	"context"
	"time"

	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

const PathSlash = "/"

const (
	program = "git"
	timeout = 5 * time.Minute
)

func Output(ctx context.Context, repo, input string, arguments ...string) ([]byte, error) {
	git := runner.Command{
		Program: program,
		Dir:     repo,
		Input:   input,
		Timeout: timeout,
	}
	return git.Output(ctx, arguments...)
}
