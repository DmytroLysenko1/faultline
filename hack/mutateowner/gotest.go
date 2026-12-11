package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const (
	goProgram      = "go"
	listTemplate   = "{{.ImportPath}}\t{{join .Deps \"\\t\"}}"
	importTemplate = "{{.ImportPath}}"
	allPackages    = "./..."
	testMainSuffix = ".test"
	variantMark    = " ["
	depsSeparator  = "\t"
	lineBreak      = "\n"
	buildFailed    = "[build failed]"
	setupFailed    = "[setup failed]"
	overlayPattern = "overlay-*.json"
	mutatedPattern = "mutant-*.go"
	scratchPattern = "mutateowner-"
	outsideVerdict = "killed only outside the owner"
)

var (
	errCleanRed = errors.New("tests fail without a mutant")
	errBroken   = errors.New("tests do not build without a mutant")
)

type outcome int

const (
	passed outcome = iota
	failed
	broken
)

type overlay struct {
	Replace map[string]string
}

type target struct {
	importPath string
	dependents []string
	scratch    string
}

type verdicts struct {
	outside  []string
	survived map[string]int
}

func judgePackage(ctx context.Context, dir string) (judged verdicts, err error) {
	found, err := mutantsOf(dir)
	if err != nil {
		return verdicts{}, err
	}
	subject, err := newTarget(ctx, dir)
	if err != nil {
		return verdicts{}, err
	}
	defer func() {
		err = errors.Join(err, os.RemoveAll(subject.scratch))
	}()
	if err := subject.cleanGreen(ctx); err != nil {
		return verdicts{}, err
	}
	return subject.judgeAll(ctx, found)
}

func newTarget(ctx context.Context, dir string) (target, error) {
	importPath, err := goOutput(ctx, "list", "-f", importTemplate, "./"+filepath.Clean(dir))
	if err != nil {
		return target{}, err
	}
	subject := target{
		importPath: strings.TrimSpace(importPath),
	}
	if subject.dependents, err = dependentsOf(ctx, subject.importPath); err != nil {
		return target{}, err
	}
	subject.scratch, err = os.MkdirTemp("", scratchPattern)
	return subject, err
}

func dependentsOf(ctx context.Context, importPath string) ([]string, error) {
	listed, err := goOutput(ctx, "list", "-test", "-f", listTemplate, allPackages)
	if err != nil {
		return nil, err
	}
	var dependents []string
	for _, line := range strings.Split(strings.TrimSpace(listed), lineBreak) {
		if tested, ok := testedDependent(line, importPath); ok {
			dependents = append(dependents, tested)
		}
	}
	return dependents, nil
}

func testedDependent(line, importPath string) (string, bool) {
	fields := strings.Split(line, depsSeparator)
	tested, isTestMain := strings.CutSuffix(fields[0], testMainSuffix)
	return tested, isTestMain && tested != importPath && dependsOn(fields[1:], importPath)
}

func dependsOn(deps []string, importPath string) bool {
	for _, dep := range deps {
		if dep == importPath || strings.HasPrefix(dep, importPath+variantMark) {
			return true
		}
	}
	return false
}

func (t target) cleanGreen(ctx context.Context) error {
	result, err := goTest(ctx, "", append([]string{t.importPath}, t.dependents...))
	if err != nil {
		return err
	}
	return cleanErrors()[result]
}

func cleanErrors() map[outcome]error {
	return map[outcome]error{
		failed: errCleanRed,
		broken: errBroken,
	}
}

func (t target) judgeAll(ctx context.Context, found []mutant) (verdicts, error) {
	result := verdicts{
		survived: map[string]int{},
	}
	for _, each := range found {
		if err := t.judge(ctx, each, &result); err != nil {
			return verdicts{}, err
		}
	}
	return result, nil
}

func (t target) judge(ctx context.Context, each mutant, result *verdicts) error {
	overlayPath, err := t.writeOverlay(each)
	if err != nil {
		return err
	}
	owner, err := goTest(ctx, overlayPath, []string{t.importPath})
	if err != nil || owner != passed {
		return err
	}
	outside, err := t.outsideOutcome(ctx, overlayPath)
	result.record(each, outside)
	return err
}

func (v *verdicts) record(each mutant, outside outcome) {
	switch outside {
	case failed:
		v.outside = append(v.outside, each.key()+" "+outsideVerdict)
	case passed:
		v.survived[each.key()] = 1
	case broken:
	}
}

func (t target) outsideOutcome(ctx context.Context, overlayPath string) (outcome, error) {
	if len(t.dependents) == 0 {
		return passed, nil
	}
	return goTest(ctx, overlayPath, t.dependents)
}

func (t target) writeOverlay(each mutant) (string, error) {
	content, err := os.ReadFile(filepath.Clean(each.file))
	if err != nil {
		return "", fmt.Errorf("read mutated file: %w", err)
	}
	mutated, err := writeScratch(t.scratch, mutatedPattern, each.apply(content))
	if err != nil {
		return "", err
	}
	original, err := filepath.Abs(each.file)
	if err != nil {
		return "", fmt.Errorf("mutated file path: %w", err)
	}
	encoded, err := json.Marshal(overlay{
		Replace: map[string]string{
			original: mutated,
		},
	})
	if err != nil {
		return "", fmt.Errorf("encode overlay: %w", err)
	}
	return writeScratch(t.scratch, overlayPattern, encoded)
}

func writeScratch(dir, pattern string, content []byte) (string, error) {
	file, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", fmt.Errorf("create scratch file: %w", err)
	}
	_, writeErr := file.Write(content)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return "", fmt.Errorf("write scratch file: %w", err)
	}
	return file.Name(), nil
}

func goTest(ctx context.Context, overlayPath string, packages []string) (outcome, error) {
	arguments := []string{"test", "-count=1", "-short"}
	if overlayPath != "" {
		arguments = append(arguments, "-overlay="+overlayPath)
	}
	output, err := goCombined(ctx, append(arguments, packages...))
	return classify(output, err)
}

func classify(output string, err error) (outcome, error) {
	if err == nil {
		return passed, nil
	}
	if _, exited := errors.AsType[*exec.ExitError](err); !exited {
		return passed, fmt.Errorf("go test: %w", err)
	}
	if strings.Contains(output, buildFailed) || strings.Contains(output, setupFailed) {
		return broken, nil
	}
	return failed, nil
}

func goCombined(ctx context.Context, arguments []string) (string, error) {
	var output bytes.Buffer
	command := exec.CommandContext(ctx, goProgram)
	command.Args = append(command.Args, arguments...)
	command.Stdout = &output
	command.Stderr = &output
	err := command.Run()
	return output.String(), err
}

func goOutput(ctx context.Context, arguments ...string) (string, error) {
	output, err := goCombined(ctx, arguments)
	if err != nil {
		return "", fmt.Errorf("go %s: %w: %s", strings.Join(arguments, " "), err, output)
	}
	return output, nil
}
