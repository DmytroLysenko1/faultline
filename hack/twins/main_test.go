package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	badCorpus         = "testdata/bad"
	goodCorpus        = "testdata/good"
	typesCorpus       = "testdata/types"
	richCorpus        = "testdata/rich"
	samePackageCorpus = "testdata/samepackage"
	generatedCorpus   = "testdata/generated"
	badGroup          = "func 40 nodes: joinUpper@alpha/alpha.go upperJoined@beta/beta.go"
	usageLine         = "usage: twins [-min n>=1] [-allow f] <root>\n"
)

func TestTwinsAcrossPackagesAreFoundAndAllowed(t *testing.T) {
	tests := []tooltest.Case{
		{
			Name: "two functions with the same shape in two packages fail",
			Args: tooltest.Args{
				Arguments: []string{badCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: badGroup + allowfile.Unlisted(allowfile.Twins, "", 1) + "\n",
			},
		},
		{
			Name: "one letter of difference in a call is no twin",
			Args: tooltest.Args{
				Arguments: []string{goodCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a count equal to its line passes silently",
			Args: tooltest.Args{
				Allow:     badGroup + " 1 — reason\n",
				Arguments: []string{badCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a count over its line fails",
			Args: tooltest.Args{
				Allow:     badGroup + " 2 — reason\n",
				Arguments: []string{badCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: allowfile.Over(allowfile.Twins, badGroup, 1, 1, 2) + "\n",
			},
		},
		{
			Name: "a line for a group that is gone fails as stale",
			Args: tooltest.Args{
				Allow:     badGroup + " 1 — reason\nfunc 99 nodes: gone@x/x.go gone@y/y.go 1 — reason\n",
				Arguments: []string{badCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: allowfile.Stale(allowfile.Twins, "func 99 nodes: gone@x/x.go gone@y/y.go", 2) + "\n",
			},
		},
		{
			Name: "two types with the same fields and methods in two packages fail",
			Args: tooltest.Args{
				Arguments: []string{typesCorpus},
			},
			Want: tooltest.Want{
				Exit: 1,
				Stdout: allowfile.Unlisted(
					allowfile.Twins,
					"type 1 methods: counter@alpha/alpha.go tally@beta/beta.go",
					1,
				) + "\n",
			},
		},
		{
			Name: "keyed literals, selectors, range, var specs and function values are compared",
			Args: tooltest.Args{
				Arguments: []string{richCorpus},
			},
			Want: tooltest.Want{
				Exit: 1,
				Stdout: allowfile.Unlisted(
					allowfile.Twins,
					"func 34 nodes: find@beta/beta.go lookup@alpha/alpha.go",
					1,
				) + "\n" +
					allowfile.Unlisted(allowfile.Twins, "func 53 nodes: Build@alpha/alpha.go Build@beta/beta.go", 1) + "\n",
			},
		},
		{
			Name: "two copies in one package are not a cross-package twin",
			Args: tooltest.Args{
				Arguments: []string{samePackageCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a gen directory and a pb.go file are skipped",
			Args: tooltest.Args{
				Arguments: []string{generatedCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
	}
	tooltest.RunTable(t, run, allowfile.Twins, tests)
}

func TestMinimumNodesDecidesWhichBodiesAreCompared(t *testing.T) {
	tests := []tooltest.Case{
		{
			Name: "a body of exactly -min nodes is compared",
			Args: tooltest.Args{
				Arguments: []string{"-min", "40", badCorpus},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: badGroup + allowfile.Unlisted(allowfile.Twins, "", 1) + "\n",
			},
		},
		{
			Name: "a body below -min is not compared",
			Args: tooltest.Args{
				Arguments: []string{"-min", "41", badCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "-min 1 is accepted",
			Args: tooltest.Args{
				Arguments: []string{"-min", "1", goodCorpus},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "-min 0 is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-min", "0", badCorpus},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: usageLine,
			},
		},
	}
	tooltest.RunTable(t, run, allowfile.Twins, tests)
}

func TestUsageAndNameFlag(t *testing.T) {
	tests := []tooltest.Case{
		{
			Name: "the allow file name is printed",
			Args: tooltest.Args{
				Arguments: []string{"-allow-name"},
			},
			Want: tooltest.Want{
				Exit:   0,
				Stdout: "twins.allow\n",
			},
		},
		{
			Name: "no root is a usage error",
			Args: tooltest.Args{},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: usageLine,
			},
		},
		{
			Name: "an allow line without a reason is a usage error",
			Args: tooltest.Args{
				Allow:     badGroup + " 1\n",
				Arguments: []string{badCorpus},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: allowfile.ErrNoReason.Error(),
			},
		},
		{
			Name: "a missing allow file is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-allow", "testdata/absent.allow", badCorpus},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: allowfile.ErrUnreadable.Error(),
			},
		},
		{
			Name: "a missing root is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"testdata/absent"},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: "twins list files",
			},
		},
		{
			Name: "an unknown flag is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-bogus", badCorpus},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: "twins flags",
			},
		},
	}
	tooltest.RunTable(t, run, allowfile.Twins, tests)
}
