package demo_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
)

const (
	modulePath     = "github.com/DmytroLysenko1/faultline/"
	serverPackage  = "./cmd/faultline"
	dockerfilePath = "deploy/dev/Dockerfile"
	loadScript     = "hack/load-scenario.sh"
	goToolchain    = "GOTOOLCHAIN"
	dockerignore   = "deploy/dev/Dockerfile.dockerignore"
	allowPrefix    = "!"
	dirSuffix      = "/"
	goBinary       = "go"
	compileCommand = "go build"
	commentPrefix  = "#"
	continuation   = "\\"

	fromInstruction = "FROM"
	copyInstruction = "COPY"
	runInstruction  = "RUN"
	argInstruction  = "ARG"
	envInstruction  = "ENV"

	goImageArgument = argInstruction + " GO_IMAGE=golang:"
)

type instruction []string

func (i instruction) String() string {
	return strings.Join(i, " ")
}

func serverSourceDirs(t *testing.T, root string) []string {
	t.Helper()
	out := outputOf(t, root, nil, goBinary, "list", "-deps", "-f", "{{.ImportPath}}", serverPackage)
	var dirs []string
	for line := range strings.Lines(out) {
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

func instructionsOf(t *testing.T, path string) []instruction {
	t.Helper()
	var instructions []instruction
	text := ""
	for _, line := range linesOf(t, path) {
		if line == "" || strings.HasPrefix(line, commentPrefix) {
			continue
		}
		part, continues := strings.CutSuffix(line, continuation)
		text += part
		if continues {
			continue
		}
		words := strings.Fields(text)
		words[0] = strings.ToUpper(words[0])
		instructions = append(instructions, words)
		text = ""
	}
	return instructions
}

func stagesOf(t *testing.T, path string) [][]instruction {
	t.Helper()
	stages := [][]instruction{nil}
	for _, words := range instructionsOf(t, path) {
		if words[0] == fromInstruction {
			stages = append(stages, nil)
		}
		last := len(stages) - 1
		stages[last] = append(stages[last], words)
	}
	return stages
}

func compilingStageOf(t *testing.T, path string) []instruction {
	t.Helper()
	for _, stage := range stagesOf(t, path) {
		if slices.ContainsFunc(stage, func(words instruction) bool {
			return words[0] == runInstruction && strings.Contains(words.String(), compileCommand)
		}) {
			return stage
		}
	}
	t.Fatalf("no stage of %s runs %s", path, compileCommand)
	return nil
}

func copiedDirs(t *testing.T, path string) map[string]bool {
	t.Helper()
	copied := map[string]bool{}
	for _, words := range compilingStageOf(t, path) {
		if words[0] == copyInstruction && len(words) > 1 {
			copied[strings.TrimSuffix(words[1], dirSuffix)] = true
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

type moduleVersions struct {
	Go        string
	Toolchain string
}

func moduleVersionsOf(t *testing.T, root string) moduleVersions {
	t.Helper()
	out := outputOf(t, root, nil, goBinary, "mod", "edit", "-json")
	var module moduleVersions
	if err := json.Unmarshal([]byte(out), &module); err != nil {
		t.Fatalf("decode the module file: %v", err)
	}
	return module
}

func imageGoVersion(t *testing.T, path string) string {
	t.Helper()
	for _, words := range instructionsOf(t, path) {
		if tag, found := strings.CutPrefix(words.String(), goImageArgument); found {
			version, _, _ := strings.Cut(tag, "-")
			return version
		}
	}
	t.Fatalf("%s has no %s", path, goImageArgument)
	return ""
}

func TestTheImageCompilesWithTheGoOfTheModule(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	want := moduleVersionsOf(t, root).Go
	if got := imageGoVersion(t, filepath.Join(root, dockerfilePath)); got != want {
		t.Errorf("%s compiles with Go %s, the module and its tests use Go %s", dockerfilePath, got, want)
	}
}

func TestTheModuleRefusesAnOlderGoThanItsToolchain(t *testing.T) {
	module := moduleVersionsOf(t, otlptest.ModuleRoot(t))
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
			t.Errorf("%s imports %s/, but %s does not COPY it into the stage that compiles", serverPackage, dir, dockerfilePath)
		}
		if !allowed[dir] {
			t.Errorf("%s imports %s/, but %s does not let it into the build context", serverPackage, dir, dockerignore)
		}
	}
}

func TestTheLoadRunBuildsTheServerAsTheImageDoes(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	image := ""
	for _, words := range compilingStageOf(t, filepath.Join(root, dockerfilePath)) {
		image += words.String() + "\n"
	}
	script := strings.Join(linesOf(t, filepath.Join(root, loadScript)), "\n")
	flags := buildFlags(t, dockerfilePath, image)
	if got := buildFlags(t, loadScript, script); got != flags {
		t.Errorf("%s builds the server with %q, the image with %q", loadScript, got, flags)
	}
	settings := goSettings(image)
	if got := goSettings(script); !slices.Equal(got, settings) || len(settings) == 0 {
		t.Errorf("%s builds the server under %q, the image under %q", loadScript, got, settings)
	}
}

func goSettings(text string) []string {
	var settings []string
	for line := range strings.Lines(text) {
		words := strings.Fields(line)
		if len(words) == 0 || words[0] != envInstruction && words[0] != "export" && !strings.Contains(line, compileCommand) {
			continue
		}
		settings = append(settings, slices.DeleteFunc(words, func(word string) bool {
			name, _, set := strings.Cut(word, "=")
			return !set || name == goToolchain || !strings.HasPrefix(strings.TrimPrefix(name, "C"), "GO")
		})...)
	}
	slices.Sort(settings)
	return settings
}

func buildFlags(t *testing.T, name, text string) string {
	t.Helper()
	for line := range strings.Lines(text) {
		_, command, compiles := strings.Cut(line, compileCommand+" ")
		flags, _, _ := strings.Cut(command, "-o ")
		if compiles && strings.Contains(command, serverPackage) {
			return flags
		}
	}
	t.Fatalf("%s does not build %s", name, serverPackage)
	return ""
}
