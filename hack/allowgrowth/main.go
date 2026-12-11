package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const defaultHead = "HEAD"

var errUsage = errors.New("usage: allowgrowth [-pr] -repo dir -base ref [-head ref]")

type options struct {
	repo        string
	base        string
	head        string
	pullRequest bool
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	lines, err := judge(context.Background(), parsed)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return report.Finish(stdout, lines)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet("allowgrowth", flag.ContinueOnError)
	set.SetOutput(stderr)
	var parsed options
	set.StringVar(&parsed.repo, "repo", "", "git repository")
	set.StringVar(&parsed.base, "base", "", "base ref")
	set.StringVar(&parsed.head, "head", defaultHead, "head ref")
	set.BoolVar(&parsed.pullRequest, "pr", false, "pull request range: find the decisions-only commit and judge around it")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("allowgrowth flags: %w", err)
	}
	if set.NArg() != 0 || parsed.repo == "" || parsed.base == "" {
		return options{}, errUsage
	}
	return parsed, nil
}

func judge(ctx context.Context, parsed options) ([]string, error) {
	repo := repositoryAt(ctx, parsed.repo)
	if parsed.pullRequest {
		request := pullRequest{
			repo: repo,
			base: parsed.base,
			head: parsed.head,
		}
		return request.check()
	}
	return compare(repo.at(parsed.base), repo.at(parsed.head))
}
