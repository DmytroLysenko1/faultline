package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/samber/lo"
)

const (
	makeProgram      = "make"
	makeDatabase     = "-p"
	makeDryRun       = "-n"
	makeBasicDebug   = "--debug=b"
	makeFile         = "-f"
	rootProbe        = "allowgrowth-roots"
	rootProbeFile    = "roots.mk"
	treeDir          = "tree"
	filesSection     = "# Files"
	filesSectionEnd  = "# files hash-table stats:"
	automaticMark    = "# automatic"
	notTargetMark    = "# Not a target:"
	recipeLine       = "\t"
	variablePrefix   = "# "
	recipeFlags      = "@+- \t"
	ignoreFlag       = "-"
	ignoredLine      = "ignores errors on recipe line "
	executionKey     = "execution"
	ceilingVariable  = "GIT_CEILING_DIRECTORIES="
	ciVariable       = "CI=true"
	environmentEqual = "="
	treeMode         = 0o755
	fileMode         = 0o644
	makeNameAt       = 1
)

type makeRunner func(dir string, arguments ...string) ([]byte, error)

type makeTarget struct {
	commands []string
	resolved []string
	defined  bool
}

type makePlan struct {
	targets   map[string]*makeTarget
	order     []string
	execution []string
}

func guardRoots() []string {
	return []string{"verify", "verify-static"}
}

func executionTargets() []string {
	return []string{".IGNORE", ".ONESHELL", ".POSIX", ".SILENT", ".NOTPARALLEL"}
}

func executionVariables() *regexp.Regexp {
	return regexp.MustCompile(`^(SHELL|\.SHELLFLAGS|MAKEFLAGS|GNUMAKEFLAGS) :?= `)
}

func inheritedEnvironment() []string {
	return []string{"PATH", "HOME", "TMPDIR", "GOCACHE", "GOMODCACHE", "GOPATH", "GOROOT", "GOPROXY", "GOFLAGS",
		"GOPRIVATE", "GONOPROXY", "GONOSUMDB", "GOSUMDB", "GOENV"}
}

func remakeLine() *regexp.Regexp {
	return regexp.MustCompile("^\\s*Must remake target [`']([^']+)'\\.$")
}

func remadeLine() *regexp.Regexp {
	return regexp.MustCompile("^\\s*Successfully remade target file [`']([^']+)'\\.$")
}

func databaseTarget() *regexp.Regexp {
	return regexp.MustCompile(`^([^#\s][^:=]*):{1,2}(\s|$)`)
}

func targetVariableLine() *regexp.Regexp {
	return regexp.MustCompile(`^# (private )?\S+ (:|::|\+|\?|!)?= `)
}

func inlineTargetVariable() *regexp.Regexp {
	return regexp.MustCompile(`^[^#\s][^:=]*: ((private )?\S+ (:|::|\+|\?|!)?= .*)$`)
}

func recipeHeader() *regexp.Regexp {
	return regexp.MustCompile(`^#  (commands|recipe) to execute`)
}

func makeAt(ctx context.Context) makeRunner {
	return func(dir string, arguments ...string) ([]byte, error) {
		command := exec.CommandContext(ctx, makeProgram, arguments...)
		command.Dir = dir
		command.Env = makeEnvironment(filepath.Dir(dir))
		var stderr bytes.Buffer
		command.Stderr = &stderr
		output, err := command.Output()
		if err != nil {
			return nil, fmt.Errorf("make %s: %w: %s", strings.Join(arguments, " "), err, strings.TrimSpace(stderr.String()))
		}
		return output, nil
	}
}

func makeEnvironment(ceiling string) []string {
	inherited := slices.DeleteFunc(os.Environ(), func(each string) bool {
		name, _, _ := strings.Cut(each, environmentEqual)
		return !slices.Contains(inheritedEnvironment(), name)
	})
	return append(inherited, ceilingVariable+ceiling, ciVariable)
}

func (r *revision) plan() (makePlan, error) {
	work, err := os.MkdirTemp("", "allowgrowth-make-")
	if err != nil {
		return makePlan{}, err
	}
	defer os.RemoveAll(work)
	dir := filepath.Join(work, treeDir)
	if err := r.materialize(dir); err != nil {
		return makePlan{}, err
	}
	roots, err := r.existingRoots(dir, filepath.Join(work, rootProbeFile))
	if err != nil || len(roots) == 0 {
		return makePlan{}, err
	}
	output, err := r.make(dir, append([]string{makeDatabase, makeDryRun, makeBasicDebug}, roots...)...)
	if err != nil {
		return makePlan{}, err
	}
	return parsePlan(normalizedPlan(output, dir)), nil
}

func (r *revision) existingRoots(dir, probe string) ([]string, error) {
	if err := os.WriteFile(probe, []byte(rootProbe+":\n"), fileMode); err != nil {
		return nil, err
	}
	output, err := r.make(dir, makeDatabase, makeDryRun, makeFile, makefilePath, makeFile, probe, rootProbe)
	if err != nil {
		return nil, err
	}
	defined := parsePlan(string(output)).targets
	return slices.DeleteFunc(guardRoots(), func(root string) bool {
		return defined[root] == nil || !defined[root].defined
	}), nil
}

func (r *revision) materialize(dir string) error {
	names, err := r.names()
	if err != nil {
		return err
	}
	for _, name := range names {
		target := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), treeMode); err != nil {
			return err
		}
		if err := os.WriteFile(target, r.files[name], fileMode); err != nil {
			return err
		}
	}
	return nil
}

func normalizedPlan(output []byte, dir string) string {
	text := string(output)
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		text = strings.ReplaceAll(text, resolved, ".")
	}
	return strings.ReplaceAll(text, dir, ".")
}

func parsePlan(output string) makePlan {
	plan := makePlan{
		targets: map[string]*makeTarget{},
	}
	commands := plan.commandLines(output)
	database := strings.SplitN(output, lineBreak+filesSection+lineBreak, 2)
	for _, line := range strings.Split(database[0], lineBreak) {
		if executionVariables().MatchString(line) {
			plan.execution = append(plan.execution, line)
		}
	}
	if len(database) > 1 {
		files, _, _ := strings.Cut(database[1], filesSectionEnd)
		plan.addDatabase(files)
	}
	for name, lines := range commands {
		plan.target(name).commands = lines
	}
	return plan
}

func (p *makePlan) target(name string) *makeTarget {
	if p.targets[name] == nil {
		p.targets[name] = &makeTarget{}
	}
	return p.targets[name]
}

func (p *makePlan) commandLines(output string) map[string][]string {
	remake, remade := remakeLine(), remadeLine()
	commands := map[string][]string{}
	current := ""
	for _, line := range strings.Split(output, lineBreak) {
		if match := remake.FindStringSubmatch(line); match != nil {
			current = match[makeNameAt]
			commands[current] = []string{}
			p.order = append(p.order, current)
			continue
		}
		if remade.MatchString(line) {
			current = ""
			continue
		}
		if current != "" {
			commands[current] = append(commands[current], line)
		}
	}
	return commands
}

func (p *makePlan) addDatabase(files string) {
	for _, block := range strings.Split(files, lineBreak+lineBreak) {
		p.addBlock(strings.Split(strings.Trim(block, lineBreak), lineBreak))
	}
}

func (p *makePlan) addBlock(block []string) {
	lines := databaseLines(block)
	header := slices.IndexFunc(lines, databaseTarget().MatchString)
	if header < 0 || slices.Contains(lines[:header], notTargetMark) {
		return
	}
	name := databaseTarget().FindStringSubmatch(lines[header])[makeNameAt]
	current := p.target(name)
	current.defined = true
	if slices.Contains(executionTargets(), name) {
		p.execution = append(p.execution, lines[header])
	}
	current.resolved = append(current.resolved, blockDetails(lines)...)
}

func databaseLines(lines []string) []string {
	return lo.Map(lines, func(line string, _ int) string {
		variable := inlineTargetVariable().FindStringSubmatch(line)
		if variable == nil {
			return line
		}
		return variablePrefix + variable[makeNameAt]
	})
}

func blockDetails(lines []string) []string {
	var ignored, variables []string
	afterAutomatic := false
	recipeLines := -1
	for _, line := range lines {
		switch {
		case recipeHeader().MatchString(line):
			recipeLines = 0
		case strings.HasPrefix(line, recipeLine) && recipeLines >= 0:
			ignored = append(ignored, ignoredErrors(line, recipeLines)...)
			recipeLines++
		case line == automaticMark:
			afterAutomatic = true
			continue
		case targetVariableLine().MatchString(line) && !afterAutomatic:
			variables = append(variables, line)
		}
		afterAutomatic = false
	}
	return slices.Concat(ignored, variables)
}

func ignoredErrors(line string, index int) []string {
	command := strings.TrimPrefix(line, recipeLine)
	flags := command[:len(command)-len(strings.TrimLeft(command, recipeFlags))]
	if !strings.Contains(flags, ignoreFlag) {
		return nil
	}
	return []string{ignoredLine + strconv.Itoa(index)}
}

func (p makePlan) tokens() []string {
	var tokens []string
	for _, name := range p.order {
		tokens = append(tokens, hackTokensOf(strings.Join(p.targets[name].commands, lineBreak))...)
	}
	return tokens
}

func (t makeTarget) digest() string {
	return digest([]byte(strings.Join(slices.Concat(t.commands, t.resolved), lineBreak)))
}
