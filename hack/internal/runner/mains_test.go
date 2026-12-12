package runner_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/runner"
)

const (
	repositoryRoot = "../../.."
	hackPackages   = "./hack/..."
	runnerPackage  = "github.com/DmytroLysenko1/faultline/hack/internal/runner"
	mainName       = "main"
	interruptible  = "runner.Interruptible("
)

var detachedContexts = []string{"context.Background()", "context.TODO()"}

type listedPackage struct {
	ImportPath string
	Name       string
	Dir        string
	GoFiles    []string
	Deps       []string
}

type contextFindings struct {
	uninterruptible []string
	detached        []string
}

func TestEveryHackMainOnTheRunnerRunsUnderInterruptible(t *testing.T) {
	var got contextFindings
	for _, pkg := range listHack(t) {
		sources := readSources(t, pkg)
		if pkg.Name == mainName && slices.Contains(pkg.Deps, runnerPackage) && !strings.Contains(sources, interruptible) {
			got.uninterruptible = append(got.uninterruptible, pkg.ImportPath)
		}
		if pkg.ImportPath != runnerPackage && detaches(sources) {
			got.detached = append(got.detached, pkg.ImportPath)
		}
	}
	if diff := cmp.Diff(contextFindings{}, got, cmp.AllowUnexported(contextFindings{})); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func detaches(sources string) bool {
	return slices.ContainsFunc(detachedContexts, func(call string) bool {
		return strings.Contains(sources, call)
	})
}

func listHack(t *testing.T) []listedPackage {
	t.Helper()
	golist := runner.Command{
		Program: "go",
		Dir:     repositoryRoot,
		Timeout: commandTimeout,
	}
	output, err := golist.Output(t.Context(), "list", "-json=ImportPath,Name,Dir,GoFiles,Deps", hackPackages)
	if err != nil {
		t.Fatal(err)
	}
	var listed []listedPackage
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var pkg listedPackage
		err := decoder.Decode(&pkg)
		if errors.Is(err, io.EOF) {
			return listed
		}
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, pkg)
	}
}

func readSources(t *testing.T, pkg listedPackage) string {
	t.Helper()
	var sources strings.Builder
	for _, name := range pkg.GoFiles {
		contents, err := os.ReadFile(filepath.Join(pkg.Dir, name))
		if err != nil {
			t.Fatal(err)
		}
		sources.Write(contents)
	}
	return sources.String()
}
