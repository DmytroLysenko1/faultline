package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/gitx/gitxtest"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
)

const (
	judgeMain     = judgeTool + "/main.go"
	baselineFile  = "hack/sleep.allow"
	renamedFile   = "b.go"
	movedSource   = "package moved\n\nfunc Moved() int {\n\treturn 1\n}\n"
	changedSource = "package a\n\nvar y = 2\n"
	newToolMain   = "hack/probe/main.go"
	newToolAllow  = "hack/probe.allow"
	strayAllow    = "hack/stray.allow"
	newToolList   = "probe\n"
	strayList     = "probe\nstray\n"
	baselineLine  = "k 1 — baseline\n"
)

func foreignCommitFinding(commit, first string) string {
	return "commit " + short(commit) + " touches hack/owner-decisions and 1 other files (first: " + first + "); " +
		"the decisions commit holds only decisions and the new hack/<tool>.allow baselines of tools absent at the base, " +
		"in bootstrap also any new hack/*.allow baselines\n"
}

func newToolDecisions(list string) string {
	return "d1 tool " + newToolMain + " - " + digest([]byte(plainSource)) + "\n" +
		"d2 tool " + toolsList + " - " + digest([]byte(list)) + "\n"
}

func (r *repository) rollOutNewTool(list string) {
	r.t.Helper()
	r.write(tree{
		newToolMain: plainSource,
		toolsList:   list,
	})
	r.commit("rollout")
}

type repository struct {
	t   *testing.T
	dir string
}

func newRepository(t *testing.T, withJudge bool) *repository {
	t.Helper()
	r := emptyRepository(t)
	r.write(tree{
		plainSource: plainSource,
	})
	if withJudge {
		r.write(tree{
			judgeMain: mainSource,
		})
	}
	r.commit("base")
	return r
}

func emptyRepository(t *testing.T) *repository {
	t.Helper()
	return &repository{
		t:   t,
		dir: gitxtest.Init(t),
	}
}

func (r *repository) git(arguments ...string) string {
	r.t.Helper()
	output, err := gitx.Output(r.t.Context(), r.dir, "", arguments...)
	if err != nil {
		r.t.Fatalf("%v", err)
	}
	return strings.TrimSpace(string(output))
}

func (r *repository) write(files tree) {
	r.t.Helper()
	writeTree(r.t, r.dir, files)
}

func (r *repository) remove(name string) {
	r.t.Helper()
	if err := os.Remove(filepath.Join(r.dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		r.t.Fatalf("remove %s: %v", name, err)
	}
}

func (r *repository) commit(message string) string {
	r.t.Helper()
	r.git("add", "-A")
	r.git("-c", "user.name=c", "-c", "user.email=c@c", "commit", "--allow-empty", "-qm", message)
	return r.git("rev-parse", "HEAD")
}

func (r *repository) decide() string {
	r.t.Helper()
	r.write(tree{
		decisionsPath: gosecDecision,
	})
	return r.commit("decisions")
}

func (r *repository) loosen(message string) string {
	r.t.Helper()
	r.write(tree{
		sourceFile: gosecNolint,
	})
	return r.commit(message)
}

func (r *repository) judgePullRequest(base string) want {
	judged := tooltest.Exited(tooltest.InContext(r.t, run), "-pr", "-repo", r.dir, "-base", base, "-head", "HEAD")
	judged.Stdout = stated(judged.Stdout, anyCommit)
	return judged
}

func (r *repository) judgeRange(base string) want {
	judged := tooltest.Exited(tooltest.InContext(r.t, run), "-repo", r.dir, "-base", base)
	judged.Stdout = stated(judged.Stdout, anyCommit)
	return judged
}

func assertWant(t *testing.T, wanted, got want) {
	t.Helper()
	if diff := cmp.Diff(wanted, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestAPullRequestWithoutDecisionsPassesOnlyWhenItTightens(t *testing.T) {
	tightened := newRepository(t, true)
	tightened.loosen("loosen")
	base := tightened.git("rev-parse", "HEAD")
	tightened.write(tree{
		sourceFile: plainSource,
	})
	tightened.commit("tighten")
	assertWant(t, want{
		Exit: 0,
	}, tightened.judgePullRequest(base))

	loosened := newRepository(t, true)
	base = loosened.git("rev-parse", "HEAD")
	loosened.loosen("loosen")
	assertWant(t, failing(short(base)+rangeMark+"HEAD: "+gosecChange), loosened.judgePullRequest(base))
}

func TestADecisionsOnlyCommitApprovesTheRolloutAfterIt(t *testing.T) {
	r := newRepository(t, true)
	base := r.git("rev-parse", "HEAD")
	r.decide()
	r.loosen("rollout")
	assertWant(t, want{
		Exit: 0,
	}, r.judgePullRequest(base))
}

func TestABrokenDecisionsCommitFails(t *testing.T) {
	mixed := newRepository(t, true)
	base := mixed.git("rev-parse", "HEAD")
	mixed.write(tree{
		decisionsPath: gosecDecision,
		sourceFile:    gosecNolint,
	})
	commit := mixed.commit("mixed")
	assertWant(t, failing(foreignCommitFinding(commit, "a.go")), mixed.judgePullRequest(base))

	twice := newRepository(t, true)
	base = twice.git("rev-parse", "HEAD")
	twice.decide()
	twice.write(tree{
		decisionsPath: gosecDecision + "D2 nolint b.go gosec - 1\n",
	})
	twice.commit("decisions again")
	assertWant(t, failing("2 commits touch hack/owner-decisions; exactly one decisions-only commit is allowed\n"),
		twice.judgePullRequest(base))
}

func TestADecisionsCommitHoldsOnlyTheBaselineOfAToolAbsentAtTheBase(t *testing.T) {
	added := newRepository(t, true)
	base := added.git("rev-parse", "HEAD")
	added.write(tree{
		decisionsPath: newToolDecisions(newToolList),
		newToolAllow:  baselineLine,
	})
	added.commit("decisions")
	added.rollOutNewTool(newToolList)
	assertWant(t, want{
		Exit: 0,
	}, added.judgePullRequest(base))

	existing := newRepository(t, true)
	existing.rollOutNewTool(newToolList)
	base = existing.git("rev-parse", "HEAD")
	existing.write(tree{
		decisionsPath: gosecDecision,
		newToolAllow:  baselineLine,
	})
	commit := existing.commit("decisions")
	assertWant(t, failing(foreignCommitFinding(commit, newToolAllow)), existing.judgePullRequest(base))

	stray := newRepository(t, true)
	base = stray.git("rev-parse", "HEAD")
	stray.write(tree{
		decisionsPath: newToolDecisions(strayList),
		strayAllow:    baselineLine,
	})
	commit = stray.commit("decisions")
	stray.rollOutNewTool(strayList)
	assertWant(t, failing(foreignCommitFinding(commit, strayAllow)), stray.judgePullRequest(base))

	readded := newRepository(t, true)
	readded.write(tree{
		newToolAllow: baselineLine,
	})
	base = readded.commit("an allow file without its tool")
	readded.remove(newToolAllow)
	readded.commit("drop the allow file")
	readded.write(tree{
		decisionsPath: newToolDecisions(newToolList),
		newToolAllow:  baselineLine,
	})
	commit = readded.commit("decisions")
	readded.rollOutNewTool(newToolList)
	assertWant(t, failing(foreignCommitFinding(commit, newToolAllow)), readded.judgePullRequest(base))
}

func TestALooseningBeforeTheDecisionsCommitFails(t *testing.T) {
	r := newRepository(t, true)
	base := r.git("rev-parse", "HEAD")
	r.loosen("loosen")
	decisions := r.decide()
	assertWant(t, failing(short(base)+rangeMark+short(decisions)+parentSuffix+": "+gosecChange), r.judgePullRequest(base))
}

func TestBootstrapNeedsTheDecisionsCommitFirst(t *testing.T) {
	ready := newRepository(t, false)
	base := ready.git("rev-parse", "HEAD")
	ready.write(tree{
		decisionsPath: gosecDecision + "D2 tool " + judgeMain + " - " + digest([]byte(mainSource)) + "\n",
		baselineFile:  "k 1 — baseline\n",
	})
	ready.commit("decisions")
	ready.write(tree{
		judgeMain: mainSource,
	})
	ready.loosen("rollout")
	assertWant(t, want{
		Exit: 0,
	}, ready.judgePullRequest(base))

	missing := newRepository(t, false)
	base = missing.git("rev-parse", "HEAD")
	missing.write(tree{
		judgeMain: mainSource,
	})
	missing.loosen("rollout")
	assertWant(t, failing("bootstrap: no hack/allowgrowth at "+short(base)+" and no decisions-only first commit\n"),
		missing.judgePullRequest("HEAD~1"))

	late := newRepository(t, false)
	base = late.git("rev-parse", "HEAD")
	late.write(tree{
		judgeMain: mainSource,
	})
	late.commit("judge")
	decisions := late.decide()
	late.loosen("rollout")
	first := " must be the first commit after " + short(base) + "\n"
	finding := "bootstrap: the owner-decisions commit " + short(decisions) + first
	assertWant(t, failing(finding), late.judgePullRequest(base))
}

func TestARangeIsJudgedAcrossRenames(t *testing.T) {
	renamed := newRepository(t, true)
	base := renamed.loosen("loosen")
	renamed.remove(sourceFile)
	renamed.write(tree{
		renamedFile: gosecNolint,
	})
	renamed.commit("rename")
	assertWant(t, want{
		Exit: 0,
	}, renamed.judgeRange(base))

	loosened := newRepository(t, true)
	base = loosened.git("rev-parse", "HEAD")
	loosened.loosen("loosen")
	assertWant(t, failing(gosecChange), loosened.judgeRange(base))
}

func TestAMovedFileKeepsItsDepguardVerdict(t *testing.T) {
	moved := newRepository(t, false)
	moved.write(withFile(depguardTree(ruleFiles+"            - \"!**/old/**\"\n"+denyLive), "old/a.go", movedSource))
	base := moved.commit("base")
	moved.remove("old/a.go")
	moved.write(withFile(depguardTree(ruleFiles+"            - \"!**/new/**\"\n"+denyLive), "new/a.go", movedSource))
	moved.commit("move")
	assertWant(t, want{
		Exit: 0,
	}, moved.judgeRange(base))
}

func TestADecisionApprovesOnlyWhenCommittedAfterTheSourceLastChanged(t *testing.T) {
	together := newRepository(t, false)
	together.write(tree{
		decisionsPath: gosecDecision,
		sourceFile:    changedSource,
	})
	base := together.commit("decision with the source")
	together.loosen("loosen")
	assertWant(t, failing(gosecChange), together.judgeRange(base))

	stale := newRepository(t, false)
	stale.decide()
	stale.write(tree{
		sourceFile: changedSource,
	})
	base = stale.commit("source after the decision")
	stale.loosen("loosen")
	assertWant(t, failing(gosecChange), stale.judgeRange(base))

	fresh := newRepository(t, false)
	base = fresh.decide()
	fresh.loosen("loosen")
	assertWant(t, want{
		Exit: 0,
	}, fresh.judgeRange(base))
}

func TestAnUndecidedChangeNamesTheLineToAppendAndTheCommitItPrecedes(t *testing.T) {
	r := newRepository(t, false)
	r.write(tree{
		decisionsPath: "d13 nolint b.go gosec - 1\n",
	})
	base := r.commit("decisions")
	r.write(tree{
		"c.go": "package a\n",
	})
	added := r.commit("add c.go")
	loosening := r.loosen("loosen")
	r.write(tree{
		"c.go": "package a\n\nvar z = 1 //nolint:lll\n",
	})
	r.commit("widen")
	got := tooltest.Exited(tooltest.InContext(t, run), "-repo", r.dir, "-base", base)
	assertWant(t, failing(
		"change nolint a.go gosec - -> 1 needs a one-shot owner decision: "+
			"append \"d14 nolint a.go gosec - 1\" to hack/owner-decisions in a commit before "+short(loosening)+"\n"+
			"change nolint c.go lll - -> 1 needs a one-shot owner decision: "+
			"append \"d15 nolint c.go lll - 1\" to hack/owner-decisions in a commit before "+short(added)+"\n"), got)
}

func TestOnlyACommitHashIsShortened(t *testing.T) {
	tests := []struct {
		name string
		args string
		want string
	}{
		{
			name: "a sha1 hash is cut to the short width",
			args: "196f09d0123456789abcdef0123456789abcdef0",
			want: "196f09d",
		},
		{
			name: "a sha256 hash is cut to the short width",
			args: strings.Repeat("ab", 32),
			want: "abababa",
		},
		{
			name: "a hash with a parent suffix keeps the suffix",
			args: "196f09d0123456789abcdef0123456789abcdef0^",
			want: "196f09d^",
		},
		{
			name: "a ref name longer than the width keeps its name",
			args: "feature/allowgrowth",
			want: "feature/allowgrowth",
		},
		{
			name: "an abbreviated hash is kept as given",
			args: "196f09d01",
			want: "196f09d01",
		},
		{
			name: "a hex-looking ref name of another length is kept",
			args: "deadbeefdeadbeef",
			want: "deadbeefdeadbeef",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, short(tt.args)); diff != "" {
				t.Errorf("short(%q) mismatch (-want +got):\n%s", tt.args, diff)
			}
		})
	}
}

func TestAnchorPrintsTheDecisionsCommitThePullRequestJudgeUses(t *testing.T) {
	none := newRepository(t, true)
	base := none.git("rev-parse", "HEAD")
	none.loosen("loosen")
	assertWant(t, want{
		Exit: 0,
	}, tooltest.Exited(tooltest.InContext(t, run), "-anchor", "-repo", none.dir, "-base", base))

	one := newRepository(t, true)
	base = one.git("rev-parse", "HEAD")
	one.loosen("before")
	decisions := one.decide()
	one.loosen("after")
	assertWant(t, want{
		Exit:   0,
		Stdout: decisions + "\n",
	}, tooltest.Exited(tooltest.InContext(t, run), "-anchor", "-repo", one.dir, "-base", base))

	twice := newRepository(t, true)
	base = twice.git("rev-parse", "HEAD")
	twice.decide()
	twice.write(tree{
		decisionsPath: gosecDecision + "D2 nolint b.go gosec - 1\n",
	})
	twice.commit("decisions again")
	assertWant(t, failing("2 commits touch hack/owner-decisions; exactly one decisions-only commit is allowed\n"),
		tooltest.Exited(tooltest.InContext(t, run), "-anchor", "-repo", twice.dir, "-base", base))
}

func TestADecisionsCommitOnAnOlderBaseAsksForARebaseInBothModes(t *testing.T) {
	r := newRepository(t, true)
	start := r.git("rev-parse", "HEAD")
	decisions := r.decide()
	r.loosen("rollout")
	branch := r.git("rev-parse", "HEAD")
	r.git("checkout", "-q", "--detach", start)
	r.write(tree{
		"c.go": "package a\n",
	})
	tip := r.commit("the base moves on")
	r.git("-c", "user.name=c", "-c", "user.email=c@c", "merge", "-q", "--no-ff", "-m", "update the branch", branch)
	stale := tooltest.Result{
		Exit: 2,
		Stderr: "the decisions commit is not on the base: " + short(decisions) + " does not descend from " + short(tip) +
			"; rebase onto " + short(tip) + "\n",
	}
	for _, base := range []string{tip, "HEAD^1"} {
		for _, mode := range []string{"-pr", "-anchor"} {
			got := tooltest.Invoke(tooltest.InContext(t, run), []string{mode, "-repo", r.dir, "-base", base})
			if diff := cmp.Diff(stale, got); diff != "" {
				t.Errorf("%s -base %s mismatch (-want +got):\n%s", mode, base, diff)
			}
		}
	}
}
