package main

import (
	"context"
	"flag"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitrange"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	prRange := false
	return gitrange.Tool{
		Name: "allowgrowth",
		Flags: func(set *flag.FlagSet) {
			set.BoolVar(&prRange, "pr", false, "pull request range: find the decisions-only commit and judge around it")
		},
		Check: func(ctx context.Context, span gitrange.Range) ([]string, error) {
			return judge(ctx, span, prRange)
		},
	}.Run(arguments, stdout, stderr)
}

func judge(ctx context.Context, span gitrange.Range, prRange bool) ([]string, error) {
	repo := repositoryAt(ctx, span.Repo)
	if prRange {
		request := pullRequest{
			repo: repo,
			base: span.Base,
			head: span.Head,
		}
		return request.check()
	}
	return compare(repo.at(span.Base), repo.at(span.Head))
}
