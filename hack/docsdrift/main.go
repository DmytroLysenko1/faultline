package main

import (
	"context"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitrange"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	return gitrange.Tool{
		Name:  "docsdrift",
		Check: drift,
	}.Run(ctx, arguments, stdout, stderr)
}
