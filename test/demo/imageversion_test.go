package demo_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/interfaces/otlp/otlptest"
	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/envtabletest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	makeBinary      = "make"
	gitBinary       = "git"
	dockerBinary    = "docker"
	imageTarget     = "image"
	buildArgFlag    = "--build-arg"
	versionPrefix   = "BUILD_"
	commentPrefix   = "#"
	continuation    = "\\"
	fromInstruction = "FROM "
	argInstruction  = "ARG "
	envInstruction  = "ENV "
	programMode     = 0o700
	printsItsWords  = "#!/bin/sh\nprintf '%s\\n' \"$@\"\n"
	doesNothing     = "#!/bin/sh\n"
	signsAnything   = "#!/bin/sh\ncat >/dev/null\nprintf '\\n[GNUPG:] SIG_CREATED \\n' >&2\necho '-----BEGIN PGP SIGNATURE-----'\n"
	commitDate      = "2026-12-01T03:04:05+05:00"
)

func versionNames(t *testing.T, root string) []string {
	t.Helper()
	accepted := envtabletest.Accepted(t, filepath.Join(root, serverPackage, envaccepted.File))
	return slices.DeleteFunc(accepted, func(name string) bool {
		return !strings.HasPrefix(name, versionPrefix)
	})
}

func writeProgram(t *testing.T, path, script string) {
	t.Helper()
	if err := os.Chmod(filetest.WriteAt(t, path, []byte(script)), programMode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func isolatedEnviron(t *testing.T, gitConfig string) []string {
	t.Helper()
	dir := t.TempDir()
	writeProgram(t, filepath.Join(dir, dockerBinary), printsItsWords)
	writeProgram(t, filepath.Join(dir, goBinary), doesNothing)
	writeProgram(t, filepath.Join(dir, "gpg"), signsAnything)
	inherited := slices.DeleteFunc(os.Environ(), func(variable string) bool {
		return slices.ContainsFunc([]string{"GIT_", "MAKE", "MFLAGS", "GNUMAKEFLAGS"}, func(prefix string) bool {
			return strings.HasPrefix(variable, prefix)
		})
	})
	return append(inherited,
		"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"GIT_CONFIG_GLOBAL="+filetest.Write(t, "gitconfig", []byte(gitConfig)),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES="+os.TempDir(),
		"GIT_AUTHOR_DATE="+commitDate,
		"GIT_COMMITTER_DATE="+commitDate,
	)
}

func outputOf(t *testing.T, dir string, environ []string, name string, args ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), name, args...)
	command.Dir = dir
	command.Env = environ
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, stderr.String())
	}
	return string(out)
}

func buildArgsOf(t *testing.T, dir string, environ []string, args ...string) []string {
	t.Helper()
	words := strings.Split(outputOf(t, dir, environ, makeBinary, append([]string{"--silent"}, args...)...), "\n")
	var pairs []string
	for index, word := range words {
		if word == buildArgFlag {
			pairs = append(pairs, words[index+1])
		}
	}
	return pairs
}

func TestBothImageTargetsPassEachVersionVariableItsOwnValue(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	var want []string
	for _, name := range versionNames(t, root) {
		want = append(want, name+"=the value of "+name)
	}
	for _, target := range []string{imageTarget, "vuln-image"} {
		t.Run(target, func(t *testing.T) {
			got := buildArgsOf(t, root, isolatedEnviron(t, ""), append([]string{target}, want...)...)
			difftest.Assert(t, "build arguments", want, got)
		})
	}
}

func commitIn(t *testing.T, dir string, environ []string) {
	t.Helper()
	outputOf(t, dir, environ, gitBinary, "init", "--quiet", "--object-format=sha1")
	outputOf(t, dir, environ, gitBinary, "-c", "user.name=t", "-c", "user.email=t@example.com",
		"commit", "--quiet", "--allow-empty", "--message=first")
}

func commitWithAnUntrackedFile(t *testing.T, dir string, environ []string) {
	t.Helper()
	commitIn(t, dir, environ)
	filetest.WriteAt(t, filepath.Join(dir, "new.go"), nil)
}

func TestTheImageIsStampedWithTheCommitOfTheCheckout(t *testing.T) {
	type args struct {
		gitConfig string
		prepare   func(t *testing.T, dir string, environ []string)
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "a clean checkout",
			args: args{
				prepare: commitIn,
			},
			want: []string{
				"BUILD_COMMIT=ea9055ddb36238da58563ddd724777c9138b93f2",
				"BUILD_COMMIT_TIME=2026-11-30T22:04:05Z",
				"BUILD_MODIFIED=false",
			},
		},
		{
			name: "an untracked file",
			args: args{
				prepare: commitWithAnUntrackedFile,
			},
			want: []string{
				"BUILD_COMMIT=ea9055ddb36238da58563ddd724777c9138b93f2",
				"BUILD_COMMIT_TIME=2026-11-30T22:04:05Z",
				"BUILD_MODIFIED=true",
			},
		},
		{
			name: "a signed commit and git settings that show signatures and hide untracked files",
			args: args{
				gitConfig: "[commit]\n\tgpgSign = true\n[log]\n\tshowSignature = true\n[status]\n\tshowUntrackedFiles = no\n",
				prepare:   commitWithAnUntrackedFile,
			},
			want: []string{
				"BUILD_COMMIT=8e54c63c058e6d5e00aa0b7ca13ad07f437d0d3d",
				"BUILD_COMMIT_TIME=2026-11-30T22:04:05Z",
				"BUILD_MODIFIED=true",
			},
		},
		{
			name: "no git repository",
			args: args{
				prepare: func(*testing.T, string, []string) {},
			},
			want: []string{
				"BUILD_COMMIT=",
				"BUILD_COMMIT_TIME=",
				"BUILD_MODIFIED=",
			},
		},
	}
	makefile := filepath.Join(otlptest.ModuleRoot(t), "Makefile")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			checkout := t.TempDir()
			environ := isolatedEnviron(t, tt.args.gitConfig)
			tt.args.prepare(t, checkout, environ)
			got := buildArgsOf(t, checkout, environ, "--file="+makefile, imageTarget)
			difftest.Assert(t, "build arguments", tt.want, got)
		})
	}
}

func lastStageOf(t *testing.T, path string) []string {
	t.Helper()
	var stage []string
	instruction := ""
	for _, line := range linesOf(t, path) {
		if line == "" || strings.HasPrefix(line, commentPrefix) {
			continue
		}
		part, continues := strings.CutSuffix(line, continuation)
		instruction += part
		if continues {
			continue
		}
		if strings.HasPrefix(instruction, fromInstruction) {
			stage = nil
		}
		stage = append(stage, instruction)
		instruction = ""
	}
	return stage
}

func TestTheLastStageOfTheImagePutsEachVersionArgumentIntoTheEnvironment(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	want := []string{"FROM ${RUNTIME_IMAGE} AS runtime"}
	var assignments []string
	for _, name := range versionNames(t, root) {
		want = append(want, argInstruction+name)
		assignments = append(assignments, name+"=${"+name+"}")
	}
	want = append(want, envInstruction+strings.Join(assignments, " "))
	got := slices.DeleteFunc(lastStageOf(t, filepath.Join(root, dockerfilePath)), func(instruction string) bool {
		return !strings.HasPrefix(instruction, fromInstruction) && !strings.Contains(instruction, versionPrefix)
	})
	difftest.Assert(t, "version instructions of the last stage", want, got)
}
