package main

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	usageLine      = "usage: ruleowner [-allow f] <module dir> [patterns...]"
	topologyOwner  = "caller-reapplies owner.Topology.Validate owner=owner"
	tenantFinding  = "caller-reapplies owner.ValidateTenant owner=owner"
	limitsFinding  = "cmd-calls-rule limits.Options.Validate owner=limits"
	sitesBadOutput = "limits.Options.Validate cmd/app/main.go:10\nowner.ValidateTenant caller/caller.go:6\n"
)

func noAllowSuffix() string {
	return allowfile.Unlisted(allowfile.RuleOwner, "", 1) + "\n"
}

func TestRuleOwnerCorpora(t *testing.T) {
	tests := []tooltest.Case{
		{
			Name: "a caller re-applying the owner rule and a cmd calling a rule fail",
			Args: tooltest.Args{
				Arguments: []string{"testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: tenantFinding + noAllowSuffix() + limitsFinding + noAllowSuffix(),
			},
		},
		{
			Name: "rules applied only by their owner pass",
			Args: tooltest.Args{
				Arguments: []string{"testdata/good"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a composite validator returning the verdict is delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-good"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "cmp.Or carrying the verdict is delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-cmpor"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a discarded verdict is not delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-discarded"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: topologyOwner + noAllowSuffix(),
			},
		},
		{
			Name: "a blank-assigned verdict is not delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-blank"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: topologyOwner + noAllowSuffix(),
			},
		},
		{
			Name: "a verdict that stays local is not delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-local"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: topologyOwner + noAllowSuffix(),
			},
		},
		{
			Name: "a carrier outside the naming grammar is not delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-name"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: topologyOwner + noAllowSuffix(),
			},
		},
		{
			Name: "a cmd calling a composite validator is a cmd call",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-cmd"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: "cmd-calls-rule owner.Topology.Validate owner=owner" + noAllowSuffix(),
			},
		},
		{
			Name: "cmp.Or dropping the verdict is not delegation",
			Args: tooltest.Args{
				Arguments: []string{"testdata/delegation-cmpor-dropped"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: topologyOwner + noAllowSuffix(),
			},
		},
		{
			Name: "-sites lists every outside use",
			Args: tooltest.Args{
				Arguments: []string{"-sites", "testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: sitesBadOutput,
			},
		},
		{
			Name: "-sites on a clean module prints nothing",
			Args: tooltest.Args{
				Arguments: []string{"-sites", "testdata/good"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
	}
	tooltest.RunTable(t, tooltest.InContext(t, run), allowfile.RuleOwner, tests)
}

func TestAllowFileRatchet(t *testing.T) {
	tests := []tooltest.Case{
		{
			Name: "a count equal to its line passes silently",
			Args: tooltest.Args{
				Allow:     tenantFinding + " 1 — reason\n" + limitsFinding + " 1 — reason\n",
				Arguments: []string{"testdata/bad"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
		{
			Name: "a count over its line fails",
			Args: tooltest.Args{
				Allow:     tenantFinding + " 2 — reason\n" + limitsFinding + " 1 — reason\n",
				Arguments: []string{"testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: allowfile.Over(allowfile.RuleOwner, tenantFinding, 1, 1, 2) + "\n",
			},
		},
		{
			Name: "a line for a finding that is gone fails as stale",
			Args: tooltest.Args{
				Allow:     tenantFinding + " 1 — r\n" + limitsFinding + " 1 — r\ncmd-calls-rule gone.Rule owner=gone 1 — r\n",
				Arguments: []string{"testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:   1,
				Stdout: allowfile.Stale(allowfile.RuleOwner, "cmd-calls-rule gone.Rule owner=gone", 3) + "\n",
			},
		},
		{
			Name: "an allow line without a reason is a usage error",
			Args: tooltest.Args{
				Allow:     tenantFinding + " 1\n",
				Arguments: []string{"testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: allowfile.ErrNoReason.Error(),
			},
		},
	}
	tooltest.RunTable(t, tooltest.InContext(t, run), allowfile.RuleOwner, tests)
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
				Stdout: "ruleowner.allow\n",
			},
		},
		{
			Name: "no module dir is a usage error",
			Args: tooltest.Args{},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: usageLine,
			},
		},
		{
			Name: "a missing allow file is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-allow", "testdata/absent.allow", "testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: allowfile.ErrUnreadable.Error(),
			},
		},
		{
			Name: "a module dir without go.mod is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"testdata/absent"},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: "ruleowner module",
			},
		},
		{
			Name: "an unknown flag is a usage error",
			Args: tooltest.Args{
				Arguments: []string{"-bogus", "testdata/bad"},
			},
			Want: tooltest.Want{
				Exit:      2,
				StderrHas: "ruleowner flags",
			},
		},
		{
			Name: "patterns after the module dir narrow the load",
			Args: tooltest.Args{
				Arguments: []string{"testdata/bad", "./owner"},
			},
			Want: tooltest.Want{
				Exit: 0,
			},
		},
	}
	tooltest.RunTable(t, tooltest.InContext(t, run), allowfile.RuleOwner, tests)
}
