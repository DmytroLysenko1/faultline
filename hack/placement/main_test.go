package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/allowfile"
	"github.com/DmytroLysenko1/faultline/hack/internal/report"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	goodCorpus    = "testdata/good"
	badCorpus     = "testdata/bad"
	corpusMap     = "placement.map"
	grammarBroken = "main.go outside the whitelist grammar: "
	bigPackage    = "internal/domain/big"
	bigFiles      = 4
	bigFileLines  = 648
	bigLines      = 2600
	usageLine     = "usage: placement [-gen] [-binaries] [-checklist f] [-owners f] [-map f] [-golangci f] [-allow f] <root>\n"
)

func extraDecl() string {
	return grammarBroken + "declaration other than import, main and one constructor" + unlistedSuffix()
}

func envOutsideOne() string {
	return "env-read outside main.go" + unlistedSuffix()
}

func unlistedSuffix() string {
	return allowfile.Unlisted(allowfile.Placement, "", 1) + "\n"
}

type args struct {
	arguments []string
}

type want struct {
	Exit   int
	Stdout string
}

func runTool(t *testing.T, arguments []string) want {
	t.Helper()
	var stdout, stderr bytes.Buffer
	exit := run(arguments, &stdout, &stderr)
	return want{
		Exit:   exit,
		Stdout: stdout.String(),
	}
}

func treeArguments(root string) []string {
	return []string{"-map", corpusMap, root}
}

func TestTreeCorporaReportEachFindingOnce(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "a tree that matches its map passes silently",
			args: args{
				arguments: treeArguments(goodCorpus),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a tree breaking every map rule fails and names each break",
			args: args{
				arguments: treeArguments(badCorpus),
			},
			want: want{
				Exit: 1,
				Stdout: "concern-duplicate-owner budget rows owner-pending,cmd/app" + unlistedSuffix() +
					"concern-not-allowed internal/domain/order retry on layer domain" + unlistedSuffix() +
					"concern-owner-not-mapped-non-cmd budget cmd/app" + unlistedSuffix() +
					"concern-owner-pending bounds" + unlistedSuffix() +
					"concern-owner-pending budget" + unlistedSuffix() +
					"concern-owner-pending exit-event" + unlistedSuffix() +
					"concern-owner-pending grammar" + unlistedSuffix() +
					"concern-owner-pending hint" + unlistedSuffix() +
					"concern-owner-pending readiness" + unlistedSuffix() +
					"concern-owner-pending render" + unlistedSuffix() +
					"concern-owner-pending restore-order" + unlistedSuffix() +
					"concern-owner-pending sizing" + unlistedSuffix() +
					"concern-owner-pending stop-order" + unlistedSuffix() +
					"env-name ORDER_FILE outside cmd" + unlistedSuffix() +
					extraDecl() +
					report.Warning("stale-row internal/domain/gone"+unlistedSuffix()),
			},
		},
		{
			name: "a value owner on a concern that needs a package fails",
			args: args{
				arguments: treeArguments("testdata/value-owner-bad"),
			},
			want: want{
				Exit:   1,
				Stdout: "concern-value-owner-not-allowed budget" + unlistedSuffix() + extraDecl(),
			},
		},
		{
			name: "warning kinds alone keep the exit clean",
			args: args{
				arguments: treeArguments("testdata/warnings"),
			},
			want: want{
				Exit: 0,
				Stdout: report.Warning("concern-undeclared cmd/app os-exit"+unlistedSuffix()) +
					report.Warning("harness-not-in-depguard pkg/footest"+unlistedSuffix()) +
					report.Warning("missing-row internal/domain/extra layer=domain row-in=placement.map"+unlistedSuffix()) +
					report.Warning("stale-row internal/domain/gone"+unlistedSuffix()),
			},
		},
		{
			name: "an undeclared exit or env read outside cmd fails on every layer",
			args: args{
				arguments: treeArguments("testdata/layer-bad"),
			},
			want: want{
				Exit: 1,
				Stdout: "concern-not-allowed internal/cli/quitter os-exit on layer cli" + unlistedSuffix() +
					"concern-not-allowed internal/cli/reader env-read on layer cli" + unlistedSuffix() +
					"concern-not-allowed internal/domain/quitter os-exit on layer domain" + unlistedSuffix() +
					"concern-not-allowed internal/domain/reader env-read on layer domain" + unlistedSuffix() +
					"concern-not-allowed pkg/quitter os-exit on layer pkg" + unlistedSuffix() +
					"concern-not-allowed pkg/reader env-read on layer pkg" + unlistedSuffix() +
					report.Warning("concern-undeclared cmd/app os-exit"+unlistedSuffix()) +
					report.Warning("concern-undeclared internal/cli/quitter os-exit"+unlistedSuffix()) +
					report.Warning("concern-undeclared internal/cli/reader env-read"+unlistedSuffix()) +
					report.Warning("concern-undeclared internal/domain/quitter os-exit"+unlistedSuffix()) +
					report.Warning("concern-undeclared internal/domain/reader env-read"+unlistedSuffix()) +
					report.Warning("concern-undeclared pkg/quitter os-exit"+unlistedSuffix()) +
					report.Warning("concern-undeclared pkg/reader env-read"+unlistedSuffix()),
			},
		},
		{
			name: "a deny rule on a parent package guards every harness below it",
			args: args{
				arguments: treeArguments("testdata/depguard-prefix-good"),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a deny rule sharing only a name prefix guards no harness",
			args: args{
				arguments: treeArguments("testdata/depguard-prefix-bad"),
			},
			want: want{
				Exit: 1,
				Stdout: "depguard-harness-not-test-row pkg/test" + unlistedSuffix() +
					report.Warning("harness-not-in-depguard pkg/testkit/clocktest"+unlistedSuffix()),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := runTool(t, tt.args.arguments)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEnvReadsStayInTheMainGrammar(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "env-main-good",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "env-main-constructor-good",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "env-environ-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-expand-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-expandenv-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-getenv-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-lookupenv-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-syscallenviron-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-syscallgetenv-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-pstack-r8-nested-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne() + extraDecl(),
			},
		},
		{
			name: "env-nested-main-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne(),
			},
		},
		{
			name: "env-nested-package-main-bad",
			want: want{
				Exit:   1,
				Stdout: envOutsideOne(),
			},
		},
		{
			name: "env-osmani-r7-bad",
			want: want{
				Exit:   1,
				Stdout: allowfile.Unlisted(allowfile.Placement, "env-read outside main.go", 3) + "\n" + extraDecl(),
			},
		},
		{
			name: "env-pstack-r7-expand-bad",
			want: want{
				Exit:   1,
				Stdout: allowfile.Unlisted(allowfile.Placement, "env-read outside main.go", 2) + "\n" + extraDecl(),
			},
		},
		{
			name: "env-main-init-bad",
			want: want{
				Exit:   1,
				Stdout: extraDecl(),
			},
		},
		{
			name: "env-main-twolookups-bad",
			want: want{
				Exit:   1,
				Stdout: extraDecl(),
			},
		},
		{
			name: "env-main-var-bad",
			want: want{
				Exit:   1,
				Stdout: extraDecl(),
			},
		},
		{
			name: "env-main-alias-bad",
			want: grammarWant("main is not one statement os.Exit(realMain(X))"),
		},
		{
			name: "env-main-fieldcall-bad",
			want: grammarWant("main is not one statement os.Exit(realMain(X))"),
		},
		{
			name: "env-main-args-bad",
			want: grammarWant("slice other than os.Args[1:]"),
		},
		{
			name: "env-main-argument-bad",
			want: grammarWant("field value is not an identifier, a package selector or os.Args[1:]"),
		},
		{
			name: "env-main-call-bad",
			want: grammarWant("field value is not an identifier, a package selector or os.Args[1:]"),
		},
		{
			name: "env-main-constructor-extra-bad",
			want: grammarWant("X is not a literal or a zero-argument constructor that returns one literal"),
		},
		{
			name: "env-main-named-import-bad",
			want: grammarWant("named or dot import"),
		},
		{
			name: "env-main-nolookup-bad",
			want: grammarWant("not exactly one Lookup: os.LookupEnv"),
		},
		{
			name: "env-main-secondfield-bad",
			want: grammarWant("env read other than Lookup: os.LookupEnv"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := runTool(t, treeArguments(filepath.Join("testdata", tt.name)))
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func grammarWant(reason string) want {
	return want{
		Exit:   1,
		Stdout: grammarBroken + reason + unlistedSuffix(),
	}
}

func TestChecklistAnswersPointAtRealCode(t *testing.T) {
	const ssot = "checklist-answer R ssot:internal/domain/order/order.go:15\n"
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "good/checklist.out",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "checklist-r-twolines.out",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "checklist-finding-outside.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer concern=sizing finding:internal/domain/order/order.go:3\n",
			},
		},
		{
			name: "checklist-r-bogus.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R ssot:nowhere/x.go:999999\n",
			},
		},
		{
			name: "checklist-r-caret.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-dot.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-grepbroken.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-missesline.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-nogrep.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-nomatch.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-optioninject.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-wide.out",
			want: want{
				Exit:   1,
				Stdout: ssot,
			},
		},
		{
			name: "checklist-r-empty.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R (empty)\nchecklist-key R grep\n",
			},
		},
		{
			name: "checklist-r-missing.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-missing R reviewer=clean-arch\n",
			},
		},
		{
			name: "checklist-r-oldgrepkey.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-key R grep\n",
			},
		},
		{
			name: "checklist-r-outsidefunc.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R ssot:internal/domain/order/order.go:11\n",
			},
		},
		{
			name: "checklist-r-pastend.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R ssot:internal/domain/order/order.go:999\n",
			},
		},
		{
			name: "checklist-r-placeholder.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R ssot:<file.go:line>\n",
			},
		},
		{
			name: "checklist-r-secondline.out",
			want: want{
				Exit:   1,
				Stdout: "checklist-answer R ssot:internal/domain/order/order.go:15,internal/domain/order/order.go:23\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checklist, err := filepath.Abs(filepath.Join("testdata", tt.name))
			if err != nil {
				t.Fatal(err)
			}
			got := runTool(t, []string{"-map", corpusMap, "-checklist", checklist, goodCorpus})
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBadChecklistNamesEveryBrokenRow(t *testing.T) {
	missing := func(row, reviewer string) string {
		return "checklist-missing " + row + " reviewer=" + reviewer + "\n"
	}
	stdout := "checklist-answer G looks-fine\nchecklist-answer O (empty)\nchecklist-answer R ssot:<file.go:line>\n" +
		"checklist-duplicate CD\nchecklist-key R grep\n" + missing("P", "concurrency")
	for _, concern := range []string{
		"bounds",
		"budget",
		"exit-event",
		"grammar",
		"hint",
		"readiness",
		"render",
		"restore-order",
		"sizing",
		"stop-order",
	} {
		stdout += missing("concern="+concern, "clean-arch")
	}
	stdout += missing("stop", "concurrency") + "checklist-reviewer K want concurrency got clean-arch\nchecklist-unknown X\n"
	checklist, err := filepath.Abs("testdata/bad/checklist.out")
	if err != nil {
		t.Fatal(err)
	}
	got := runTool(t, []string{"-map", corpusMap, "-checklist", checklist, goodCorpus})
	want := want{
		Exit:   1,
		Stdout: stdout,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestAllowLinesOnlyFailGrowthOfFailingKinds(t *testing.T) {
	tests := []struct {
		name  string
		allow string
		want  want
	}{
		{
			name:  "a failing finding at its allowed count passes silently",
			allow: "env-read outside main.go 1 — reason\n",
			want: want{
				Exit: 0,
			},
		},
		{
			name:  "a failing finding over its allowed count fails",
			allow: "env-read outside main.go 0 — reason\n",
			want: want{
				Exit:   1,
				Stdout: allowfile.Over(allowfile.Placement, "env-read outside main.go", 1, 1, 0) + "\n",
			},
		},
		{
			name:  "a failing finding under its allowed count passes and asks to shrink",
			allow: "env-read outside main.go 2 — reason\n",
			want: want{
				Exit:   0,
				Stdout: report.Warning(allowfile.Shrunk(allowfile.Placement, "env-read outside main.go", 1, 1)) + "\n",
			},
		},
		{
			name:  "a line for a finding that is gone passes and names the stale line",
			allow: "env-read outside main.go 1 — reason\nenv-read outside cmd.go 1 — reason\n",
			want: want{
				Exit:   0,
				Stdout: report.Warning(allowfile.Stale(allowfile.Placement, "env-read outside cmd.go", 2)) + "\n",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allow := filepath.Join(t.TempDir(), "placement.allow")
			writeFile(t, allow, tt.allow)
			got := runTool(t, []string{"-map", corpusMap, "-allow", allow, "testdata/env-nested-main-bad"})
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSplitPlanRatchetsOnlyGrowth(t *testing.T) {
	tests := []struct {
		name string
		row  string
		want want
	}{
		{
			name: "a package over the limit without a split plan fails",
			row:  bigPackage + " layer=domain concerns=rule",
			want: want{
				Exit:   1,
				Stdout: fmt.Sprintf("package-over-limit %s %d lines, no split-plan%s", bigPackage, bigLines, unlistedSuffix()),
			},
		},
		{
			name: "a package at its split maximum passes silently",
			row:  fmt.Sprintf("%s layer=domain concerns=rule split-plan=TBD max=%d", bigPackage, bigLines),
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a package that shrank below its split maximum passes silently",
			row:  fmt.Sprintf("%s layer=domain concerns=rule split-plan=TBD max=%d", bigPackage, bigLines+1),
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a package that grew over its split maximum warns",
			row:  fmt.Sprintf("%s layer=domain concerns=rule split-plan=TBD max=%d", bigPackage, bigLines-1),
			want: want{
				Exit: 0,
				Stdout: report.Warning(fmt.Sprintf("split-ratchet %s %d lines, map max=%d%s",
					bigPackage,
					bigLines,
					bigLines-1,
					unlistedSuffix(),
				)),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := filetest.Copy(t, goodCorpus)
			writeBigPackage(t, filepath.Join(root, bigPackage))
			mapped, err := os.ReadFile(filepath.Join(goodCorpus, corpusMap))
			if err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(root, corpusMap), tt.row+"\n"+string(mapped))
			got := runTool(t, treeArguments(root))
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func writeBigPackage(t *testing.T, dir string) {
	t.Helper()
	for file := range bigFiles {
		var body strings.Builder
		body.WriteString("package big\n\n")
		for line := range bigFileLines {
			fmt.Fprintf(&body, "const value%d_%d = %d\n", file, line, line)
		}
		writeFile(t, filepath.Join(dir, fmt.Sprintf("big%d.go", file)), body.String())
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestGenPrintsAMapForTheTree(t *testing.T) {
	pending := func(concern string) string {
		return "concern=" + concern + " owner=owner-pending check=judgement reviewer=clean-arch\n"
	}
	stdout := "cmd/app layer=cmd concerns=env-read,exit-map,os-exit,signal,wiring\n" +
		"internal/domain/order layer=domain concerns=rule\n"
	for _, concern := range []string{
		"bounds",
		"budget",
		"exit-event",
		"grammar",
		"hint",
		"readiness",
		"render",
		"restore-order",
		"sizing",
		"stop-order",
	} {
		stdout += pending(concern)
	}
	got := runTool(t, []string{"-map", corpusMap, "-gen", goodCorpus})
	want := want{
		Exit:   0,
		Stdout: stdout,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestUsageAndInputErrors(t *testing.T) {
	tests := []struct {
		name string
		args args
		want want
	}{
		{
			name: "allow-name prints the allow file name",
			args: args{
				arguments: []string{"-allow-name"},
			},
			want: want{
				Exit:   0,
				Stdout: "placement.allow\n",
			},
		},
		{
			name: "no root is a usage error",
			args: args{
				arguments: []string{},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "two roots are a usage error",
			args: args{
				arguments: []string{goodCorpus, badCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "an unknown flag is a usage error",
			args: args{
				arguments: []string{"-nope", goodCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a missing map is an input error",
			args: args{
				arguments: []string{"-map", "absent.map", goodCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a missing golangci config is an input error",
			args: args{
				arguments: []string{"-map", corpusMap, "-golangci", "absent.yml", goodCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a missing allow file is an input error",
			args: args{
				arguments: []string{"-map", corpusMap, "-allow", "absent.allow", goodCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a missing checklist is an input error",
			args: args{
				arguments: []string{"-map", corpusMap, "-checklist", "absent.out", goodCorpus},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a missing root is an input error",
			args: args{
				arguments: []string{"-map", corpusMap, "testdata/absent"},
			},
			want: want{
				Exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := runTool(t, tt.args.arguments)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUsageLineGoesToStderr(t *testing.T) {
	var stdout, stderr bytes.Buffer
	exit := run(nil, &stdout, &stderr)
	got := want{
		Exit:   exit,
		Stdout: stderr.String(),
	}
	want := want{
		Exit:   2,
		Stdout: usageLine,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}
