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

const (
	tool        = "docsdrift"
	defaultHead = "HEAD"
)

var errUsage = errors.New("usage: docsdrift -repo dir -base ref [-head ref]")

type options struct {
	repo string
	base string
	head string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(arguments []string, stdout, stderr io.Writer) int {
	parsed, err := parse(arguments, stderr)
	if err != nil {
		return report.Usage(stderr, err)
	}
	lines, err := drift(context.Background(), parsed)
	if err != nil {
		return report.Usage(stderr, err)
	}
	return report.Finish(stdout, lines)
}

func parse(arguments []string, stderr io.Writer) (options, error) {
	set := flag.NewFlagSet(tool, flag.ContinueOnError)
	set.SetOutput(stderr)
	var parsed options
	set.StringVar(&parsed.repo, "repo", "", "git repository")
	set.StringVar(&parsed.base, "base", "", "base ref")
	set.StringVar(&parsed.head, "head", defaultHead, "head ref")
	if err := set.Parse(arguments); err != nil {
		return options{}, fmt.Errorf("%s flags: %w", tool, err)
	}
	if parsed.repo == "" || parsed.base == "" || set.NArg() != 0 {
		return options{}, errUsage
	}
	return parsed, nil
}
