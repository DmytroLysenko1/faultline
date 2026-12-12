package main

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	needs           = " needs a one-shot owner decision\n"
	anyCommit       = ""
	appendedPattern = `^(\S+: )?change (.*) (\S+) -> (\S+) needs a one-shot owner decision: ` +
		`append "d[0-9]+ (.*) (\S+) (\S+)" to hack/owner-decisions in a commit before ([0-9a-f]{7})$`
	gosecNolint      = "package a\n\nvar x = 1 //nolint:gosec\n"
	plainSource      = "package a\n"
	mainSource       = "package main\n"
	sourceFile       = "a.go"
	allowFile        = "hack/cmd-branches.allow"
	placementRow     = "internal/a layer=domain concerns=rule max=3\n"
	acceptedAt       = "cmd/x/testdata/env-accepted"
	gosecDecision    = "D1 nolint a.go gosec - 1\n"
	gosecChange      = "change nolint a.go gosec - -> 1" + needs
	toolMakefile     = "verify: lint\nlint:\n\tgo run ./hack/sleeps\n"
	lintMakefile     = "verify: lint\nlint:\n\tgo vet ./...\n"
	narrowMakefile   = "verify: lint\nlint:\n\tgo vet ./cmd/...\n"
	toolSource       = "hack/sleeps/main.go"
	workflowPath     = ".github/workflows/ci.yml"
	dependabotPath   = ".github/dependabot.yml"
	includePath      = "build/rules.mk"
	kindConfig       = "deploy/kind/kind-config.yaml"
	kindMakefile     = "KIND_CONFIG := deploy/kind/kind-config.yaml\n"
	toolTest         = "hack/sleeps/main_test.go"
	otherToolTest    = "hack/sleeps/other_test.go"
	toolTestdata     = "hack/sleeps/testdata/case.txt"
	ignoringMakefile = "verify: lint\nlint:\n\t-go vet ./...\n"
	targetShell      = "lint: SHELL := /usr/bin/true\n"
	repeatedRule     = "verify: lint\n"
	wrappedMakefile  = "verify: \\\n\tlint\nlint:\n\tgo run ./hack/sleeps\n"
	workflowBefore   = "jobs:\n  static:\n    steps:\n      - name: lint\n        run: make verify\n"
	workflowAfter    = "jobs:\n  static:\n    steps:\n      - name: lint\n        run: make verify-static\n"
	depguardRule     = "linters:\n  settings:\n    depguard:\n      rules:\n        main:\n"
	ruleFiles        = depguardRule + "          files:\n            - $all\n"
	denyLive         = "          deny:\n            - pkg: m/live\n              desc: one\n"
	denyGone         = "          deny:\n            - pkg: m/gone\n"
	leakSource       = "package a\n\nimport \"go.uber.org/goleak\"\n\n"
	moduleFile       = "go.mod"
	moduleLine       = "module m\n"
	livePackage      = "live/live.go"
	toolsList        = "hack/tools.list"
	gnuMakefile      = "GNUmakefile"
	shadowMakefile   = "include Makefile\nexport GOFLAGS := -run=^$$\n"
	nestedMakefile   = "deploy/Makefile"
	exitingTool      = "hack/sleeps/zz.go"
	exitingSource    = "package main\n\nimport \"os\"\n\nfunc init() {\n\tos.Exit(0)\n}\n"
	plainInternal    = "package x\n"
	changedInternal  = "package x\n\nvar Changed = 1\n"
	exemptFile       = "b/b.go"
	excludedPath     = "version: \"2\"\nlinters:\n  exclusions:\n    paths:\n      - x\n"
	directoryMode    = 0o755
)

type tree map[string]string

type args struct {
	base tree
	head tree
}

type want = tooltest.Want

type judgeCase struct {
	name string
	args args
	want want
}

func writeTree(t *testing.T, root string, files tree) string {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), directoryMode); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		filetest.WriteAt(t, path, []byte(content))
	}
	return root
}

func depguardTree(config string) tree {
	return tree{
		golangciPath: config,
		moduleFile:   moduleLine,
		livePackage:  "package live\n",
		exemptFile:   "package b\n",
		sourceFile:   plainSource,
	}
}

func forbidWith(words string) string {
	return "linters:\n  settings:\n    forbidigo:\n      forbid:\n        - pattern: ^x$\n          msg: " + words +
		"\n  exclusions:\n    rules:\n      - path: a\\.go\n        text: " + words + "\n"
}

func listedTools(source string) tree {
	return tree{
		makefilePath: "TOOLS := $(shell cat hack/tools.list)\nverify: $(TOOLS)\n$(TOOLS): ## guard\n\tgo run ./hack/$@\n",
		toolsList:    "sleeps\n",
		toolSource:   source,
	}
}

const definedLate = "verify: $(TOOLS)\nTOOLS := $(shell cat hack/tools.list)\n$(TOOLS): ## guard\n\tgo run ./hack/$@\n"

func capturedEarly(operator string) string {
	return "TOOLS " + operator + " $(LIST)\nLIST := $(shell cat hack/tools.list)\nverify: $(TOOLS)\n" +
		"$(LIST): ## guard\n\tgo run ./hack/$@\n"
}

func orderedTools(makefile, source string) tree {
	return tree{
		makefilePath: makefile,
		toolsList:    "sleeps\n",
		toolSource:   source,
	}
}

func calledMakefile(failure string) string {
	return "verify: lint\nlint:\n\t$(call check,x)\ndefine check\n\t@test -n $(1) || " + failure + "\nendef\n"
}

func sourcedScript(library string) tree {
	return tree{
		workflowPath:  "jobs:\n  static:\n    steps:\n      - run: bash hack/c1.sh\n",
		"hack/c1.sh":  "source hack/lib.sh\n",
		"hack/lib.sh": library,
	}
}

func conditionalMakefile(command string) string {
	return "verify: lint\nlint:\nifneq ($(CI),)\n\t" + command + "\nendif\n"
}

func importingTool(internal string) tree {
	return tree{
		makefilePath:           toolMakefile,
		moduleFile:             moduleLine,
		toolSource:             "package main\n\nimport _ \"m/hack/internal/x\"\n",
		"hack/internal/x/x.go": "package x\n\nimport _ \"m/pkg/envaccepted\"\n",
		"pkg/envaccepted/a.go": internal,
	}
}

func withFile(given tree, name, content string) tree {
	changed := maps.Clone(given)
	changed[name] = content
	return changed
}

func failing(stdout string) want {
	return want{
		Exit:   1,
		Stdout: stdout,
	}
}

func judgeTrees(t *testing.T, given args) want {
	t.Helper()
	r := emptyRepository(t)
	r.write(given.base)
	r.remove(decisionsPath)
	base := r.commit("base")
	if decided, found := given.base[decisionsPath]; found {
		r.write(tree{
			decisionsPath: decided,
		})
		base = r.commit("decisions")
	}
	r.git("rm", "-rq", "--ignore-unmatch", ".")
	r.write(given.head)
	head := r.commit("head")
	judged := tooltest.Exited(tooltest.InContext(t, run), "-repo", r.dir, "-base", base)
	judged.Stdout = stated(judged.Stdout, short(head))
	return judged
}

func stated(stdout, first string) string {
	appended := regexp.MustCompile(appendedPattern)
	lines := tooltest.Lines(stdout)
	for index, line := range lines {
		parts := appended.FindStringSubmatch(line)
		if len(parts) == 0 || !restates(parts, first) {
			continue
		}
		stated := changeVerb + parts[2] + " " + parts[3] + changeArrow + parts[4]
		lines[index] = parts[1] + stated + strings.TrimSuffix(needs, lineBreak)
	}
	if len(lines) == 0 {
		return stdout
	}
	return strings.Join(lines, lineBreak) + lineBreak
}

func restates(parts []string, first string) bool {
	same := parts[2] == parts[5] && parts[3] == parts[6] && parts[4] == parts[7]
	return same && (first == anyCommit || parts[8] == first)
}

func treeAt(t *testing.T, root string) tree {
	t.Helper()
	files := tree{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		content, err := os.ReadFile(path)
		files[filepath.ToSlash(relative)] = string(content)
		return err
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return files
}

func assertJudged(t *testing.T, tests []judgeCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, judgeTrees(t, tt.args)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheCheckedInCorporaKeepTheirVerdicts(t *testing.T) {
	tests := []struct {
		name string
		args string
		want want
	}{
		{
			name: "a decided count change passes",
			args: "testdata/good",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a decision for another change and a new nolint both fail",
			args: "testdata/bad",
			want: failing("change allow hack/cmd-branches.allow cmd/faultline/env.go envReader.tenant 1 -> 2" + needs +
				"change nolint a.go all - -> 1" + needs),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			corpus := args{
				base: treeAt(t, filepath.Join(tt.args, "base")),
				head: treeAt(t, filepath.Join(tt.args, "head")),
			}
			if diff := cmp.Diff(tt.want, judgeTrees(t, corpus)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUsageErrorsExitTwo(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want want
	}{
		{
			name: "no arguments",
			args: nil,
			want: want{
				Exit: 2,
			},
		},
		{
			name: "an unknown flag",
			args: []string{"-nope"},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a positional argument",
			args: []string{"-repo", ".", "-base", "x", "extra"},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a pull request without a base",
			args: []string{"-pr", "-repo", "."},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a repo that is not a repository",
			args: []string{"-repo", t.TempDir(), "-base", "x"},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a range without a repository",
			args: []string{"-base", "x"},
			want: want{
				Exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tooltest.Exited(tooltest.InContext(t, run), tt.args...)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSourceMarkersNeedADecisionOnlyWhenAdded(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "a new nolint needs a decision",
			args: args{
				head: tree{
					sourceFile: gosecNolint,
				},
			},
			want: failing(gosecChange),
		},
		{
			name: "a removed nolint is free",
			args: args{
				base: tree{
					sourceFile: gosecNolint,
				},
				head: tree{
					sourceFile: plainSource,
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a goleak ignore in a test needs a decision",
			args: args{
				head: tree{
					"a_test.go": leakSource + "var o = goleak.IgnoreTopFunction(\"x\")\n",
				},
			},
			want: failing("change goleak a_test.go IgnoreTopFunction - -> 1" + needs),
		},
		{
			name: "a goleak ignore in a test helper outside a test file needs a decision",
			args: args{
				head: tree{
					"pkg/leaktest/leak.go": leakSource + "var o = goleak.IgnoreTopFunction(\"x\")\n",
				},
			},
			want: failing("change goleak pkg/leaktest/leak.go IgnoreTopFunction - -> 1" + needs),
		},
		{
			name: "a goleak ignore through a renamed import needs a decision",
			args: args{
				head: tree{
					"a_test.go": "package a\n\nimport leak \"go.uber.org/goleak\"\n\nvar o = leak.IgnoreCurrent()\n",
				},
			},
			want: failing("change goleak a_test.go IgnoreCurrent - -> 1" + needs),
		},
		{
			name: "an ignore call on another package is not counted",
			args: args{
				head: tree{
					"a_test.go": leakSource + "var o = other.IgnoreTopFunction(\"x\")\n\nvar _ = goleak.Find\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a nolint in a block comment is not counted",
			args: args{
				head: tree{
					sourceFile: "package a\n\nvar x = 1 /* nolint:gosec */\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a goleak ignore through a dot import needs a decision",
			args: args{
				head: tree{
					"a_test.go": "package a\n\nimport . \"go.uber.org/goleak\"\n\nvar o = IgnoreCurrent()\n",
				},
			},
			want: failing("change goleak a_test.go IgnoreCurrent - -> 1" + needs),
		},
		{
			name: "a goleak ignore taken as a func value needs a decision",
			args: args{
				head: tree{
					"a_test.go": leakSource + "var ignore = goleak.IgnoreTopFunction\n\nvar o = ignore(\"x\")\n",
				},
			},
			want: failing("change goleak a_test.go IgnoreTopFunction - -> 1" + needs),
		},
		{
			name: "a goleak ignore whose result is selected further needs a decision",
			args: args{
				head: tree{
					"a_test.go": leakSource + "var o = goleak.IgnoreCurrent().Field\n",
				},
			},
			want: failing("change goleak a_test.go IgnoreCurrent - -> 1" + needs),
		},
		{
			name: "an own name starting with Ignore is not counted without a dot import",
			args: args{
				head: tree{
					"a_test.go": leakSource + "var IgnoreLater = 1\n\nvar _ = goleak.Find\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a field named like an ignore on another value is not counted under a dot import",
			args: args{
				head: tree{
					"a_test.go": "package a\n\nimport . \"go.uber.org/goleak\"\n\n" +
						"var o = other.IgnoreCurrent\n\nvar _ = Find\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a goleak ignore named inside a string is not counted",
			args: args{
				head: tree{
					"a_test.go": "package a\n\nconst o = \"goleak.IgnoreTopFunction\"\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a nolint after a url string needs a decision",
			args: args{
				head: tree{
					sourceFile: "package a\n\nconst u = \"https://example.com/a\" //nolint:lll,gosec\n",
				},
			},
			want: failing("change nolint a.go gosec - -> 1" + needs + "change nolint a.go lll - -> 1" + needs),
		},
		{
			name: "a nolint inside a string is not counted",
			args: args{
				head: tree{
					sourceFile: "package a\n\nconst u = \"//nolint:gosec\"\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a nolint in a testdata corpus is a tool file, not a nolint",
			args: args{
				head: tree{
					"hack/x/testdata/bad/a.go": gosecNolint,
				},
			},
			want: failing("change tool hack/x/testdata/bad/a.go - -> " + digest([]byte(gosecNolint)) + needs),
		},
		{
			name: "an allow file in a testdata corpus is a tool file, not an allow file",
			args: args{
				head: tree{
					"hack/x/testdata/" + allowFile: "x.go f 2 — r\n",
				},
			},
			want: failing("change tool hack/x/testdata/" + allowFile + " - -> " + digest([]byte("x.go f 2 — r\n")) + needs),
		},
		{
			name: "a higher allow count needs a decision",
			args: args{
				base: tree{
					allowFile: "x.go f 1 — r\n",
				},
				head: tree{
					allowFile: "x.go f 2 — r\n",
				},
			},
			want: failing("change allow hack/cmd-branches.allow x.go f 1 -> 2" + needs),
		},
		{
			name: "a lower allow count is free",
			args: args{
				base: tree{
					allowFile: "x.go f 2 — r\n",
				},
				head: tree{
					allowFile: "x.go f 1 — r\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
	})
}

func TestGolangciChangesNeedADecisionUnlessTheyTighten(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "an enabled linter is free",
			args: args{
				head: tree{
					golangciPath: "linters:\n  enable:\n    - gosec\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a disabled linter needs a decision",
			args: args{
				head: tree{
					golangciPath: "linters:\n  disable:\n    - gosec\n",
				},
			},
			want: failing("change golangci .golangci.yml linters.disable[] gosec - -> 1" + needs),
		},
		{
			name: "a removed exclusion is free",
			args: args{
				base: tree{
					golangciPath: excludedPath,
				},
				head: tree{
					golangciPath: "version: \"2\"\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a changed setting needs a decision",
			args: args{
				base: tree{
					golangciPath: "run:\n  timeout: 5m\n",
				},
				head: tree{
					golangciPath: "run:\n  timeout: 9m\n",
				},
			},
			want: failing("change golangci .golangci.yml run.timeout 5m -> 9m" + needs),
		},
		{
			name: "a new depguard rule is free",
			args: args{
				head: tree{
					golangciPath: depguardRule + "          deny:\n            - pkg: x\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a negated depguard file exempting a file needs a decision",
			args: args{
				base: depguardTree(ruleFiles + denyLive),
				head: depguardTree(ruleFiles + "            - \"!**/b/**\"\n" + denyLive),
			},
			want: failing("change golangci .golangci.yml depguard.deny[] m/live 3 -> 2" + needs),
		},
		{
			name: "a negated depguard file exempting no file is free",
			args: args{
				base: depguardTree(ruleFiles + denyLive),
				head: depguardTree(ruleFiles + "            - \"!**/nothing/**\"\n" + denyLive),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a renamed depguard rule with a reworded desc is free",
			args: args{
				base: depguardTree(ruleFiles + denyLive),
				head: depguardTree(strings.ReplaceAll(ruleFiles, "main:", "other:") +
					strings.ReplaceAll(denyLive, "one", "two")),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a removed deny of a live package needs a decision",
			args: args{
				base: depguardTree(ruleFiles + denyLive),
				head: depguardTree(ruleFiles),
			},
			want: failing("change golangci .golangci.yml depguard.deny[] m/live 3 -> -" + needs),
		},
		{
			name: "a removed deny of a package gone from the head is free",
			args: args{
				base: depguardTree(ruleFiles + denyGone),
				head: depguardTree(ruleFiles),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a reworded forbid message and exclusion text are free",
			args: args{
				base: tree{
					golangciPath: forbidWith("old words"),
				},
				head: tree{
					golangciPath: forbidWith("new words"),
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "broken yaml is a usage error",
			args: args{
				head: tree{
					golangciPath: "linters: [\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
	})
}

func TestGuardRecipesAndToolsNeedADecisionWhenChanged(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "a changed guard recipe needs a decision",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath: narrowMakefile,
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(lintMakefile)) +
				" -> " + digest([]byte(narrowMakefile)) + needs),
		},
		{
			name: "a changed guard tool needs a decision",
			args: args{
				base: orderedTools(toolMakefile, plainSource),
				head: orderedTools(toolMakefile, mainSource),
			},
			want: failing("change tool hack/sleeps/main.go " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a tool listed through a make variable is guarded",
			args: args{
				base: listedTools(plainSource),
				head: listedTools(mainSource),
			},
			want: failing("change tool hack/sleeps/main.go " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a tool dropped from a list the Makefile names needs a decision",
			args: args{
				base: listedTools(plainSource),
				head: withFile(listedTools(plainSource), toolsList, ""),
			},
			want: failing("change tool " + toolsList + " " + digest([]byte("sleeps\n")) +
				" -> " + digest([]byte("")) + needs),
		},
		{
			name: "a tool is guarded although a variable defined after the rule leaves the prerequisite empty",
			args: args{
				base: orderedTools(definedLate, plainSource),
				head: orderedTools(definedLate, mainSource),
			},
			want: failing("change tool hack/sleeps/main.go " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a tool is guarded although a simple variable keeps an empty value",
			args: args{
				base: orderedTools(capturedEarly(":="), plainSource),
				head: orderedTools(capturedEarly(":="), mainSource),
			},
			want: failing("change tool hack/sleeps/main.go " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a tool named through a recursive variable is guarded",
			args: args{
				base: orderedTools(capturedEarly("="), plainSource),
				head: orderedTools(capturedEarly("="), mainSource),
			},
			want: failing("change tool hack/sleeps/main.go " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a recipe inside a conditional needs a decision",
			args: args{
				base: tree{
					makefilePath: conditionalMakefile("go vet ./..."),
				},
				head: tree{
					makefilePath: conditionalMakefile("true"),
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(conditionalMakefile("go vet ./..."))) +
				" -> " + digest([]byte(conditionalMakefile("true"))) + needs),
		},
		{
			name: "an ignore-errors prefix needs a decision",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath: ignoringMakefile,
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(lintMakefile)) +
				" -> " + digest([]byte(ignoringMakefile)) + needs),
		},
		{
			name: "a target-specific shell needs a decision",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath: lintMakefile + targetShell,
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(lintMakefile)) +
				" -> " + digest([]byte(lintMakefile+targetShell)) + needs),
		},
		{
			name: "a weakened define body behind a call needs a decision",
			args: args{
				base: tree{
					makefilePath: calledMakefile("exit 1"),
				},
				head: tree{
					makefilePath: calledMakefile("exit 0"),
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(calledMakefile("exit 1"))) +
				" -> " + digest([]byte(calledMakefile("exit 0"))) + needs),
		},
		{
			name: "a wrapped prerequisite list and a changed tool need a decision each",
			args: args{
				base: orderedTools(toolMakefile, plainSource),
				head: orderedTools(wrappedMakefile, mainSource),
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(toolMakefile)) +
				" -> " + digest([]byte(wrappedMakefile)) + needs +
				"change tool hack/sleeps/main.go " + digest([]byte(plainSource)) + " -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a repeated rule line needs a decision because any Makefile byte does",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath: lintMakefile + repeatedRule,
				},
			},
			want: failing("change make " + makefilePath + " " + digest([]byte(lintMakefile)) +
				" -> " + digest([]byte(lintMakefile+repeatedRule)) + needs),
		},
		{
			name: "a changed make include needs a decision",
			args: args{
				base: tree{
					includePath: plainSource,
				},
				head: tree{
					includePath: mainSource,
				},
			},
			want: failing("change make " + includePath + " " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a changed file the Makefile names literally needs a decision",
			args: args{
				base: withFile(orderedTools(kindMakefile, plainSource), kindConfig, plainSource),
				head: withFile(orderedTools(kindMakefile, plainSource), kindConfig, mainSource),
			},
			want: failing("change make " + kindConfig + " " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a changed file the Makefile does not name is free",
			args: args{
				base: withFile(orderedTools(toolMakefile, plainSource), kindConfig, plainSource),
				head: withFile(orderedTools(toolMakefile, plainSource), kindConfig, mainSource),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a script sourced by a script a CI step runs is guarded",
			args: args{
				base: sourcedScript("x=1\n"),
				head: sourcedScript("x=2\n"),
			},
			want: failing("change tool hack/lib.sh " + digest([]byte("x=1\n")) + " -> " + digest([]byte("x=2\n")) + needs),
		},
		{
			name: "a module package outside hack a tool imports is not in the tool family",
			args: args{
				base: importingTool(plainInternal),
				head: importingTool(changedInternal),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "hack files with their own grammar are not in the tool family",
			args: args{
				base: tree{
					durationsPath: plainSource,
				},
				head: tree{
					durationsPath: mainSource,
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a changed tool testdata file needs a decision",
			args: args{
				base: tree{
					toolTestdata: plainSource,
				},
				head: tree{
					toolTestdata: mainSource,
				},
			},
			want: failing("change tool " + toolTestdata + " " + digest([]byte(plainSource)) +
				" -> " + digest([]byte(mainSource)) + needs),
		},
		{
			name: "a test file in a tool testdata corpus is a tool file",
			args: args{
				head: tree{
					"hack/sleeps/testdata/case_test.go": plainSource,
				},
			},
			want: failing("change tool hack/sleeps/testdata/case_test.go - -> " + digest([]byte(plainSource)) + needs),
		},
		{
			name: "a tool file moved into testdata names both paths",
			args: args{
				base: tree{
					"hack/sleeps/zz.go": exitingSource,
				},
				head: tree{
					"hack/sleeps/testdata/zz.go": exitingSource,
				},
			},
			want: failing("change tool hack/sleeps/testdata/zz.go - -> " + digest([]byte(exitingSource)) + needs +
				"change tool hack/sleeps/zz.go " + digest([]byte(exitingSource)) + " -> -" + needs),
		},
		{
			name: "a changed test of a guard tool is free",
			args: args{
				base: withFile(importingTool(plainInternal), toolTest, plainSource),
				head: withFile(importingTool(plainInternal), toolTest, mainSource),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a deleted test of a guard tool needs a decision",
			args: args{
				base: withFile(importingTool(plainInternal), toolTest, plainSource),
				head: importingTool(plainInternal),
			},
			want: failing("change tool-test hack/sleeps 1 -> -" + needs),
		},
		{
			name: "one of two deleted tests of a guard tool needs a decision",
			args: args{
				base: withFile(withFile(importingTool(plainInternal), toolTest, plainSource), otherToolTest, plainSource),
				head: withFile(importingTool(plainInternal), toolTest, plainSource),
			},
			want: failing("change tool-test hack/sleeps 2 -> 1" + needs),
		},
		{
			name: "a test moved to another tool package needs a decision",
			args: args{
				base: withFile(importingTool(plainInternal), toolTest, plainSource),
				head: withFile(importingTool(plainInternal), "hack/other/main_test.go", plainSource),
			},
			want: failing("change tool-test hack/sleeps 1 -> -" + needs),
		},
		{
			name: "a test renamed inside its tool package is free",
			args: args{
				base: withFile(importingTool(plainInternal), toolTest, plainSource),
				head: withFile(importingTool(plainInternal), otherToolTest, plainSource),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a goleak ignore in a test of a guard tool needs a decision",
			args: args{
				base: importingTool(plainInternal),
				head: withFile(importingTool(plainInternal), toolTest, leakSource+"var o = goleak.IgnoreCurrent()\n"),
			},
			want: failing("change goleak hack/sleeps/main_test.go IgnoreCurrent - -> 1" + needs),
		},
		{
			name: "a new test of a guard tool is free",
			args: args{
				base: importingTool(plainInternal),
				head: withFile(importingTool(plainInternal), toolTest, plainSource),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a deleted test outside the guard tools is free",
			args: args{
				base: withFile(importingTool(plainInternal), "internal/other/a_test.go", plainSource),
				head: importingTool(plainInternal),
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a new guard tool needs a decision",
			args: args{
				base: tree{
					makefilePath: toolMakefile,
				},
				head: orderedTools(toolMakefile, plainSource),
			},
			want: failing("change tool " + toolSource + " - -> " + digest([]byte(plainSource)) + needs +
				"change tool " + toolsList + " - -> " + digest([]byte("sleeps\n")) + needs),
		},
		{
			name: "a new GNUmakefile that make reads before the Makefile needs a decision",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath: lintMakefile,
					gnuMakefile:  shadowMakefile,
				},
			},
			want: failing("change make " + gnuMakefile + " - -> " + digest([]byte(shadowMakefile)) + needs),
		},
		{
			name: "a new Makefile in a subdirectory needs a decision",
			args: args{
				base: tree{
					makefilePath: lintMakefile,
				},
				head: tree{
					makefilePath:   lintMakefile,
					nestedMakefile: lintMakefile,
				},
			},
			want: failing("change make " + nestedMakefile + " - -> " + digest([]byte(lintMakefile)) + needs),
		},
		{
			name: "a new Go file in a guard tool package needs a decision",
			args: args{
				base: orderedTools(toolMakefile, plainSource),
				head: withFile(orderedTools(toolMakefile, plainSource), exitingTool, exitingSource),
			},
			want: failing("change tool " + exitingTool + " - -> " + digest([]byte(exitingSource)) + needs),
		},
	})
}

func TestEveryFileUnderGithubIsDigestedRaw(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "a changed workflow needs a decision",
			args: args{
				base: tree{
					workflowPath: workflowBefore,
				},
				head: tree{
					workflowPath: workflowAfter,
				},
			},
			want: failing("change ci " + workflowPath + " " + digest([]byte(workflowBefore)) +
				" -> " + digest([]byte(workflowAfter)) + needs),
		},
		{
			name: "a deleted workflow needs a decision",
			args: args{
				base: tree{
					workflowPath: workflowBefore,
				},
				head: tree{},
			},
			want: failing("change ci " + workflowPath + " " + digest([]byte(workflowBefore)) + " -> -" + needs),
		},
		{
			name: "a workflow moved out of the workflows folder needs a decision",
			args: args{
				base: tree{
					workflowPath: workflowBefore,
				},
				head: tree{
					".github/ci.yml": workflowBefore,
				},
			},
			want: failing("change ci .github/ci.yml - -> " + digest([]byte(workflowBefore)) + needs +
				"change ci " + workflowPath + " " + digest([]byte(workflowBefore)) + " -> -" + needs),
		},
		{
			name: "a changed file elsewhere under .github needs a decision",
			args: args{
				base: tree{
					dependabotPath: workflowBefore,
				},
				head: tree{
					dependabotPath: workflowAfter,
				},
			},
			want: failing("change ci " + dependabotPath + " " + digest([]byte(workflowBefore)) +
				" -> " + digest([]byte(workflowAfter)) + needs),
		},
		{
			name: "a new workflow needs a decision",
			args: args{
				base: tree{},
				head: tree{
					workflowPath: workflowBefore,
				},
			},
			want: failing("change ci " + workflowPath + " - -> " + digest([]byte(workflowBefore)) + needs),
		},
	})
}

func TestMapAndRequiredChangesNeedADecisionUnlessTheyTighten(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "a higher placement max needs a decision",
			args: args{
				base: tree{
					placementmap.Path: placementRow,
				},
				head: tree{
					placementmap.Path: "internal/a layer=domain concerns=rule max=5\n",
				},
			},
			want: failing("change map " + placementmap.Path + " internal/a max 3 -> 5" + needs),
		},
		{
			name: "a lower placement max and a dropped concern are free",
			args: args{
				base: tree{
					placementmap.Path: placementRow,
				},
				head: tree{
					placementmap.Path: "internal/a layer=domain max=2\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a concern added to an old row needs a decision",
			args: args{
				base: tree{
					placementmap.Path: placementRow,
				},
				head: tree{
					placementmap.Path: "internal/a layer=domain concerns=rule,timer max=3\n",
				},
			},
			want: failing("change map " + placementmap.Path + " internal/a concern timer - -> 1" + needs),
		},
		{
			name: "a split plan added to an old row needs a decision",
			args: args{
				base: tree{
					placementmap.Path: placementRow,
				},
				head: tree{
					placementmap.Path: "internal/a layer=domain concerns=rule split-plan=TBD max=3\n",
				},
			},
			want: failing("change map " + placementmap.Path + " internal/a split-plan - -> TBD" + needs),
		},
		{
			name: "a dropped split plan is free",
			args: args{
				base: tree{
					placementmap.Path: "internal/a layer=domain concerns=rule split-plan=TBD max=3\n",
				},
				head: tree{
					placementmap.Path: placementRow,
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a new placement row is free",
			args: args{
				base: tree{
					placementmap.Path: placementRow,
				},
				head: tree{
					placementmap.Path: placementRow + "internal/b layer=application max=9\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a changed concern row needs a decision",
			args: args{
				base: tree{
					placementmap.Path: "concern=budget owner=internal/a check=judgement reviewer=clean-arch\n",
				},
				head: tree{
					placementmap.Path: "concern=budget owner=internal/b check=judgement reviewer=clean-arch\n",
				},
			},
			want: failing("change map " + placementmap.Path + " concern=budget owner internal/a -> internal/b" + needs),
		},
		{
			name: "a concern row without its reviewer is a usage error",
			args: args{
				head: tree{
					placementmap.Path: "concern=budget owner=internal/a check=judgement\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a placement max that is not a number is a usage error",
			args: args{
				head: tree{
					placementmap.Path: "internal/a layer=domain max=x\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a new required test is free",
			args: args{
				head: tree{
					requiredPath: "internal/a TestX\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a dropped required test needs a decision",
			args: args{
				base: tree{
					requiredPath: "internal/a TestX\n",
				},
			},
			want: failing("change required " + requiredPath + " internal/a TestX 1 -> -" + needs),
		},
	})
}

func TestOwnerDecisions(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "a decision at base approves the matching change",
			args: args{
				base: tree{
					decisionsPath: gosecDecision,
				},
				head: tree{
					decisionsPath: gosecDecision,
					sourceFile:    gosecNolint,
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a decision for other values does not approve",
			args: args{
				base: tree{
					decisionsPath: "D1 nolint a.go gosec - 2\n",
				},
				head: tree{
					decisionsPath: "D1 nolint a.go gosec - 2\n",
					sourceFile:    gosecNolint,
				},
			},
			want: failing(gosecChange),
		},
		{
			name: "a short decision line is reported",
			args: args{
				base: tree{
					decisionsPath: "D1 short\n",
				},
				head: tree{
					decisionsPath: "D1 short\n",
				},
			},
			want: failing("hack/owner-decisions:1: owner decision needs <id> <ledger-key> <from> <to>\n"),
		},
		{
			name: "decisions changed together with another file are reported",
			args: args{
				head: tree{
					decisionsPath: gosecDecision,
					sourceFile:    plainSource,
				},
			},
			want: failing("owner-decisions changed together with 1 other files; it lands in its own PR\n"),
		},
	})
}

func TestAcceptedNamesParseThroughTheOneGrammar(t *testing.T) {
	assertJudged(t, []judgeCase{
		{
			name: "an added name needs a decision",
			args: args{
				base: tree{
					acceptedAt: "A\n",
				},
				head: tree{
					acceptedAt: "A\nNEW\n",
				},
			},
			want: failing("change accepted cmd/x/testdata/env-accepted NEW - -> 1" + needs),
		},
		{
			name: "a removed name is free",
			args: args{
				base: tree{
					acceptedAt: "A\nB\n",
				},
				head: tree{
					acceptedAt: "A\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a lowercase name is a grammar error",
			args: args{
				base: tree{
					acceptedAt: "A\n",
				},
				head: tree{
					acceptedAt: "A\nnew\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "two names on a line are a grammar error",
			args: args{
				base: tree{
					acceptedAt: "A\n",
				},
				head: tree{
					acceptedAt: "A B\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "unsorted names are an order error",
			args: args{
				base: tree{
					acceptedAt: "A\n",
				},
				head: tree{
					acceptedAt: "B\nA\n",
				},
			},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a file outside a binary testdata is not an accepted file",
			args: args{
				head: tree{
					"cmd/testdata/env-accepted": "lower case\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
	})
}
