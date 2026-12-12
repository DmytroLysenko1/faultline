package main

import (
	"context"
	"flag"
	"io"
	"os"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitrange"
	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

func main() {
	os.Exit(runner.Interruptible(run))
}

func run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	prRange := false
	anchorOnly := false
	return gitrange.Tool{
		Name: "allowgrowth",
		Flags: func(set *flag.FlagSet) {
			set.BoolVar(&prRange, "pr", false, "pull request range: find the decisions-only commit and judge around it")
			set.BoolVar(&anchorOnly, "anchor", false, "print the decisions-only commit of the range the -pr judge uses")
		},
		Check: func(ctx context.Context, span gitrange.Range) ([]string, error) {
			if anchorOnly {
				request, err := requestOf(ctx, span)
				if err != nil {
					return nil, err
				}
				return printAnchor(stdout, request)
			}
			return judge(ctx, span, prRange)
		},
	}.Run(ctx, arguments, stdout, stderr)
}

func requestOf(ctx context.Context, span gitrange.Range) (pullRequest, error) {
	repo := repositoryAt(ctx, span.Repo)
	resolved, err := repo.git.text("rev-parse", "--verify", span.Base+commitPeel)
	if err != nil {
		return pullRequest{}, err
	}
	return pullRequest{
		repo: repo,
		base: strings.TrimSpace(resolved),
		head: span.Head,
	}, nil
}

func judge(ctx context.Context, span gitrange.Range, prRange bool) ([]string, error) {
	request, err := requestOf(ctx, span)
	if err != nil {
		return nil, err
	}
	if prRange {
		return request.check()
	}
	return compare(request.repo.at(request.base), request.repo.at(span.Head))
}
