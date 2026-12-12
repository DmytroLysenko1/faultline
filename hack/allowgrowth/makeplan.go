package main

import (
	"bytes"
	"context"
	"errors"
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
	noRecipe         = -1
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
		command := exec.CommandContext(ctx, makeProgram)
		command.Args = append(command.Args, arguments...)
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

func (r *revision) plan() (plan makePlan, err error) {
	work, err := os.MkdirTemp("", "allowgrowth-make-")
	if err != nil {
		return makePlan{}, err
	}
	defer func() {
		err = errors.Join(err, os.RemoveAll(work))
	}()
	return r.planIn(work)
}

func (r *revision) planIn(work string) (makePlan, error) {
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
		if err := writeTreeFile(filepath.Join(dir, filepath.FromSlash(name)), r.files[name]); err != nil {
			return err
		}
	}
	return nil
}

func writeTreeFile(target string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(target), treeMode); err != nil {
		return err
	}
	return os.WriteFile(target, content, fileMode)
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
	variables, database, _ := strings.Cut(output, lineBreak+filesSection+lineBreak)
	plan.execution = slices.DeleteFunc(strings.Split(variables, lineBreak), func(line string) bool {
		return !executionVariables().MatchString(line)
	})
	files, _, _ := strings.Cut(database, filesSectionEnd)
	plan.addDatabase(files)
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
		match := remake.FindStringSubmatch(line)
		switch {
		case match != nil:
			current = match[makeNameAt]
			commands[current] = []string{}
			p.order = append(p.order, current)
		case remade.MatchString(line):
			current = ""
		case current != "":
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

type blockReader struct {
	ignored        []string
	variables      []string
	afterAutomatic bool
	recipeLines    int
}

func blockDetails(lines []string) []string {
	reader := blockReader{
		recipeLines: noRecipe,
	}
	for _, line := range lines {
		reader.read(line)
	}
	return slices.Concat(reader.ignored, reader.variables)
}

func (r *blockReader) read(line string) {
	afterAutomatic := r.afterAutomatic
	r.afterAutomatic = line == automaticMark
	switch {
	case recipeHeader().MatchString(line):
		r.recipeLines = 0
	case r.inRecipe(line):
		r.ignored = append(r.ignored, ignoredErrors(line, r.recipeLines)...)
		r.recipeLines++
	case targetVariableLine().MatchString(line) && !afterAutomatic:
		r.variables = append(r.variables, line)
	}
}

func (r *blockReader) inRecipe(line string) bool {
	return strings.HasPrefix(line, recipeLine) && r.recipeLines != noRecipe
}

func ignoredErrors(line string, index int) []string {
	command := strings.TrimPrefix(line, recipeLine)
	flags := command[:len(command)-len(strings.TrimLeft(command, recipeFlags))]
	if !strings.Contains(flags, ignoreFlag) {
		return nil
	}
	return []string{ignoredLine + strconv.Itoa(index)}
}

func (p *makePlan) tokens() []string {
	return lo.FlatMap(p.order, func(name string, _ int) []string {
		return hackTokensOf(strings.Join(p.targets[name].commands, lineBreak))
	})
}

func (t makeTarget) digest() string {
	return digest([]byte(strings.Join(slices.Concat(t.commands, t.resolved), lineBreak)))
}
