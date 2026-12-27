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
	makeBinary     = "make"
	gitBinary      = "git"
	dockerBinary   = "docker"
	imageTarget    = "image"
	buildArgFlag   = "--build-arg"
	versionPrefix  = "BUILD_"
	printsItsWords = "#!/bin/sh\nprintf '%s\\n' \"$@\"\n"
	doesNothing    = "#!/bin/sh\n"
	signsAnything  = "#!/bin/sh\ncat >/dev/null\nprintf '\\n[GNUPG:] SIG_CREATED \\n' >&2\necho '-----BEGIN PGP SIGNATURE-----'\n"
	trackedFile    = "tracked.go"
	commitDate     = "2026-12-01T03:04:05+05:00"
)

func versionNames(t *testing.T, root string) []string {
	t.Helper()
	accepted := envtabletest.Accepted(t, filepath.Join(root, serverPackage, envaccepted.File))
	return slices.DeleteFunc(accepted, func(name string) bool {
		return !strings.HasPrefix(name, versionPrefix)
	})
}

func isolatedEnviron(t *testing.T, gitConfig string) []string {
	t.Helper()
	dir := t.TempDir()
	filetest.ExecutableAt(t, filepath.Join(dir, dockerBinary), []byte(printsItsWords))
	filetest.ExecutableAt(t, filepath.Join(dir, goBinary), []byte(doesNothing))
	filetest.ExecutableAt(t, filepath.Join(dir, "gpg"), []byte(signsAnything))
	inherited := slices.DeleteFunc(os.Environ(), func(variable string) bool {
		return slices.ContainsFunc([]string{"GIT_", "MAKE", "MFLAGS", "GNUMAKEFLAGS"}, func(prefix string) bool {
			return strings.HasPrefix(variable, prefix)
		})
	})
	return append(inherited,
		"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"GIT_CONFIG_GLOBAL="+filetest.Write(t, "gitconfig", []byte(gitConfig)),
		"GIT_CONFIG_NOSYSTEM=1",
		"TZ=XYZ-05:30",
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

func dockerWordsOf(t *testing.T, dir string, environ []string, args ...string) []string {
	t.Helper()
	printed := outputOf(t, dir, environ, makeBinary, append([]string{"--silent"}, args...)...)
	return strings.Split(strings.TrimSuffix(printed, "\n"), "\n")
}

func buildArgsOf(words []string) []string {
	var pairs []string
	for index, word := range words[1:] {
		if words[index] == buildArgFlag {
			pairs = append(pairs, word)
		}
	}
	return pairs
}

func TestBothImageTargetsPassEachVersionVariableItsOwnValue(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	var values, flags []string
	for _, name := range versionNames(t, root) {
		value := name + "=the value of " + name
		values = append(values, value)
		flags = append(flags, buildArgFlag, value)
	}
	tests := []struct {
		name string
		want []string
	}{
		{
			name: imageTarget,
			want: []string{"-t", "faultline:dev", "."},
		},
		{
			name: "vuln-image",
			want: []string{"--output", "type=local,dest=tmp/image", "."},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dockerWordsOf(t, root, isolatedEnviron(t, ""), append([]string{tt.name}, values...)...)
			want := slices.Concat([]string{"build", "-f", dockerfilePath}, flags, tt.want)
			difftest.Assert(t, "words of the docker command", want, got)
		})
	}
}

func commitIn(t *testing.T, dir string, environ []string) {
	t.Helper()
	filetest.WriteAt(t, filepath.Join(dir, trackedFile), []byte("one"))
	outputOf(t, dir, environ, gitBinary, "init", "--quiet", "--object-format=sha1")
	outputOf(t, dir, environ, gitBinary, "add", trackedFile)
	outputOf(t, dir, environ, gitBinary, "-c", "user.name=t", "-c", "user.email=t@example.com",
		"commit", "--quiet", "--message=first")
}

func commitWithAnUntrackedFile(t *testing.T, dir string, environ []string) {
	t.Helper()
	commitIn(t, dir, environ)
	filetest.WriteAt(t, filepath.Join(dir, "new.go"), nil)
}

func commitThenEdit(t *testing.T, dir string, environ []string) {
	t.Helper()
	commitIn(t, dir, environ)
	filetest.WriteAt(t, filepath.Join(dir, trackedFile), []byte("edited"))
}

func commitThenStage(t *testing.T, dir string, environ []string) {
	t.Helper()
	commitThenEdit(t, dir, environ)
	outputOf(t, dir, environ, gitBinary, "add", trackedFile)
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
				"BUILD_COMMIT=eecd3376fad850ca716d36eced6ab412981188b7",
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
				"BUILD_COMMIT=eecd3376fad850ca716d36eced6ab412981188b7",
				"BUILD_COMMIT_TIME=2026-11-30T22:04:05Z",
				"BUILD_MODIFIED=true",
			},
		},
		{
			name: "an edited tracked file",
			args: args{
				prepare: commitThenEdit,
			},
			want: []string{
				"BUILD_COMMIT=eecd3376fad850ca716d36eced6ab412981188b7",
				"BUILD_COMMIT_TIME=2026-11-30T22:04:05Z",
				"BUILD_MODIFIED=true",
			},
		},
		{
			name: "a staged edit",
			args: args{
				prepare: commitThenStage,
			},
			want: []string{
				"BUILD_COMMIT=eecd3376fad850ca716d36eced6ab412981188b7",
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
				"BUILD_COMMIT=66659411ac22d6ee6baaeffa7327eee3e28c0203",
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
			environ := append(isolatedEnviron(t, tt.args.gitConfig), "GIT_CEILING_DIRECTORIES="+filepath.Dir(checkout))
			tt.args.prepare(t, checkout, environ)
			got := buildArgsOf(dockerWordsOf(t, checkout, environ, "--file="+makefile, imageTarget))
			difftest.Assert(t, "build arguments", tt.want, got)
		})
	}
}

func TestTheLastStageOfTheImagePutsEachVersionArgumentIntoTheEnvironment(t *testing.T) {
	root := otlptest.ModuleRoot(t)
	want := []string{"FROM ${RUNTIME_IMAGE} AS runtime"}
	assignments := envInstruction
	for _, name := range versionNames(t, root) {
		want = append(want, argInstruction+" "+name)
		assignments += " " + name + "=${" + name + "}"
	}
	want = append(want, assignments)
	stages := stagesOf(t, filepath.Join(root, dockerfilePath))
	var got []string
	for _, words := range stages[len(stages)-1] {
		text := words.String()
		if words[0] == fromInstruction || strings.Contains(text, versionPrefix) {
			got = append(got, text)
		}
	}
	difftest.Assert(t, "version instructions of the last stage", want, got)
}
