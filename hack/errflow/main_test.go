package main

import (
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	loggedCorpus   = "testdata/logged"
	notFoundCorpus = "testdata/notfound"
	wrapVerbCorpus = "testdata/wrapverb"
	cleanCorpus    = "testdata/clean"
	missingCorpus  = "testdata/missing"
	lineBreak      = "\n"
)

func unlisted(keys ...string) string {
	var lines strings.Builder
	for _, key := range keys {
		lines.WriteString(allowfile.Unlisted(allowfile.ErrFlow, key, 1) + lineBreak)
	}
	return lines.String()
}

func runTable(t *testing.T, tests []tooltest.Case) {
	t.Helper()
	tooltest.RunTable(t, tooltest.InContext(t, run), allowfile.ErrFlow, tests)
}

func TestACleanCorpusPassesAndAllowLinesAreCounted(t *testing.T) {
	loggedKey := "error-logged-and-returned store/store.go Store.LogsAndReturns"
	runTable(t, []tooltest.Case{
		{
			Name: "a repository that logs only at the final handler and checks before mapping passes",
			Args: tooltest.Args{
				Arguments: []string{cleanCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "an allow line for a finding that is gone is stale",
			Args: tooltest.Args{
				Allow:     loggedKey + " 1 — reason\n",
				Arguments: []string{cleanCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: allowfile.Stale(allowfile.ErrFlow, loggedKey, 1) + lineBreak,
			},
		},
	})
}

func TestUsageAndName(t *testing.T) {
	runTable(t, []tooltest.Case{
		{
			Name: "the allow file name is printed",
			Args: tooltest.Args{
				Arguments: []string{"-allow-name"},
			},
			Want: tooltest.Want{
				Exit:   0,
				Stdout: "errflow.allow\n",
			},
		},
		{
			Name: "no root is a usage error",
			Args: tooltest.Args{
				Arguments: []string{},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: errUsage.Error(),
			},
		},
		{
			Name: "two roots are a usage error",
			Args: tooltest.Args{
				Arguments: []string{cleanCorpus, cleanCorpus},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: errUsage.Error(),
			},
		},
		{
			Name: "an unknown flag is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-bogus", cleanCorpus},
			},
			Want: tooltest.Want{
				Exit: 2,
			},
		},
		{
			Name: "an allow line without a reason is a usage error",
			Args: tooltest.Args{
				Allow:     "error-logged-and-returned store/store.go Store.Find 1\n",
				Arguments: []string{cleanCorpus},
			},
			Want: tooltest.Want{
				Exit: 2,
			},
		},
		{
			Name: "a missing root is a usage error",
			Args: tooltest.Args{
				Arguments: []string{missingCorpus},
			},
			Want: tooltest.Want{
				Exit: 2,
			},
		},
	})
}
