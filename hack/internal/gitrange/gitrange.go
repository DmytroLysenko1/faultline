package gitrange

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/DmytroLysenko1/faultline/hack/internal/report"
)

const defaultHead = "HEAD"

var ErrUsage = errors.New("-repo dir and -base ref are required, -head ref is optional, no arguments")

type Range struct {
	Repo string
	Base string
	Head string
}

type Tool struct {
	Name  string
	Flags func(set *flag.FlagSet)
	Check func(ctx context.Context, span Range) ([]string, error)
}

func (t Tool) Run(ctx context.Context, arguments []string, stdout, stderr io.Writer) int {
	return report.Run(stdout, stderr, func() (report.Verdict, error) {
		span, err := t.parse(arguments, stderr)
		if err != nil {
			return report.Verdict{}, err
		}
		lines, err := t.Check(ctx, span)
		return report.Verdict{
			Failing: lines,
		}, err
	})
}

func (t Tool) parse(arguments []string, stderr io.Writer) (Range, error) {
	set, span := t.flagSet(stderr)
	if err := set.Parse(arguments); err != nil {
		return Range{}, fmt.Errorf("%s flags: %w", t.Name, err)
	}
	if set.NArg() != 0 || span.Repo == "" || span.Base == "" {
		return Range{}, fmt.Errorf("%s: %w", t.Name, ErrUsage)
	}
	return *span, nil
}

func (t Tool) flagSet(stderr io.Writer) (*flag.FlagSet, *Range) {
	set := flag.NewFlagSet(t.Name, flag.ContinueOnError)
	set.SetOutput(stderr)
	span := &Range{}
	set.StringVar(&span.Repo, "repo", "", "git repository")
	set.StringVar(&span.Base, "base", "", "base ref")
	set.StringVar(&span.Head, "head", defaultHead, "head ref")
	if t.Flags != nil {
		t.Flags(set)
	}
	return set, span
}
