package demo_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/envtabletest"
)

const (
	modulePath     = "github.com/DmytroLysenko1/faultline/"
	serverPackage  = "./cmd/faultline"
	dockerfilePath = "deploy/dev/Dockerfile"
	dockerignore   = "deploy/dev/Dockerfile.dockerignore"
	copyPrefix     = "COPY "
	allowPrefix    = "!"
	dirSuffix      = "/"
	goBinary       = "go"
	makeBinary     = "make"
	argPrefix      = "ARG "
	buildArgFlag   = "--build-arg"
	envAssignment  = "%[1]s=${%[1]s}"
	serverAccepted = "cmd/faultline/testdata/env-accepted"
)

func serverSourceDirs(t *testing.T, root string) []string {
	t.Helper()
	list := exec.CommandContext(t.Context(), goBinary, "list", "-deps", "-f", "{{.ImportPath}}", serverPackage)
	list.Dir = root
	var stderr bytes.Buffer
	list.Stderr = &stderr
	out, err := list.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	var dirs []string
	for line := range strings.Lines(string(out)) {
		local, found := strings.CutPrefix(strings.TrimSpace(line), modulePath)
		if found {
			dirs = append(dirs, strings.SplitN(local, dirSuffix, 2)[0])
		}
	}
	slices.Sort(dirs)
	return slices.Compact(dirs)
}

func linesOf(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		lines = append(lines, strings.TrimSpace(scanner.Text()))
	}
	return lines
}

func copiedDirs(t *testing.T, path string) map[string]bool {
	t.Helper()
	copied := map[string]bool{}
	for _, line := range linesOf(t, path) {
		fields := strings.Fields(strings.TrimPrefix(line, copyPrefix))
		if strings.HasPrefix(line, copyPrefix) && len(fields) > 0 {
			copied[strings.TrimSuffix(fields[0], dirSuffix)] = true
		}
	}
	return copied
}

func allowedDirs(t *testing.T, path string) map[string]bool {
	t.Helper()
	allowed := map[string]bool{}
	for _, line := range linesOf(t, path) {
		if entry, found := strings.CutPrefix(line, allowPrefix); found {
			allowed[strings.TrimSuffix(entry, dirSuffix)] = true
		}
	}
	return allowed
}

func TestTheModuleRefusesAnOlderGoThanItsToolchain(t *testing.T) {
	edit := exec.CommandContext(t.Context(), goBinary, "mod", "edit", "-json")
	edit.Dir = otlptest.ModuleRoot(t)
	out, err := edit.Output()
	if err != nil {
		t.Fatalf("go mod edit -json: %v", err)
	}
	var module struct {
		Go        string
		Toolchain string
	}
	if err := json.Unmarshal(out, &module); err != nil {
		t.Fatalf("decode the module file: %v", err)
	}
	if module.Toolchain != "" {
		t.Errorf("the module asks for %s but accepts Go %s, so an image with an older Go still builds; raise the go line and drop the toolchain line", module.Toolchain, module.Go)
	}
}

func TestTheImageBuildSeesEveryPackageOfTheServer(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	copied := copiedDirs(t, filepath.Join(root, dockerfilePath))
	allowed := allowedDirs(t, filepath.Join(root, dockerignore))
	for _, dir := range serverSourceDirs(t, root) {
		if !copied[dir] {
			t.Errorf("%s imports %s/, but %s does not COPY it", serverPackage, dir, dockerfilePath)
		}
		if !allowed[dir] {
			t.Errorf("%s imports %s/, but %s does not let it into the build context", serverPackage, dir, dockerignore)
		}
	}
}

func imageBuildArgs(t *testing.T, root string) []string {
	t.Helper()
	dryRun := exec.CommandContext(t.Context(), makeBinary, "-n", "image")
	dryRun.Dir = root
	out, err := dryRun.Output()
	if err != nil {
		t.Fatalf("make -n image: %v", err)
	}
	fields := strings.Fields(string(out))
	var names []string
	for index, field := range fields[:len(fields)-1] {
		if field == buildArgFlag {
			name, _, _ := strings.Cut(fields[index+1], "=")
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func TestTheImageHandsTheServerTheVersionItWasBuiltFrom(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	names := envtabletest.Accepted(t, filepath.Join(root, serverAccepted))
	difftest.Assert(t, "build arguments of make image", names, imageBuildArgs(t, root))
	dockerfile := linesOf(t, filepath.Join(root, dockerfilePath))
	runtime := strings.Join(dockerfile[slices.Index(dockerfile, "FROM ${RUNTIME_IMAGE} AS runtime"):], "\n")
	for _, name := range names {
		if !strings.Contains(runtime, argPrefix+name+"\n") || !strings.Contains(runtime, fmt.Sprintf(envAssignment, name)) {
			t.Errorf("the runtime stage of %s does not put the build argument %s into the environment", dockerfilePath, name)
		}
	}
}
