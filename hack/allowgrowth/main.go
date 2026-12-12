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
	anchorOnly := false
	return gitrange.Tool{
		Name: "allowgrowth",
		Flags: func(set *flag.FlagSet) {
			set.BoolVar(&prRange, "pr", false, "pull request range: find the decisions-only commit and judge around it")
			set.BoolVar(&anchorOnly, "anchor", false, "print the decisions-only commit of the range the -pr judge uses")
		},
		Check: func(ctx context.Context, span gitrange.Range) ([]string, error) {
			if anchorOnly {
				return printAnchor(stdout, requestOf(ctx, span))
			}
			return judge(ctx, span, prRange)
		},
	}.Run(arguments, stdout, stderr)
}

func requestOf(ctx context.Context, span gitrange.Range) pullRequest {
	return pullRequest{
		repo: repositoryAt(ctx, span.Repo),
		base: span.Base,
		head: span.Head,
	}
}

func judge(ctx context.Context, span gitrange.Range, prRange bool) ([]string, error) {
	request := requestOf(ctx, span)
	if prRange {
		return request.check()
	}
	return compare(request.repo.at(span.Base), request.repo.at(span.Head))
}
