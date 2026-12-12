package gitx_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
)

func TestOutputRunsGitInTheRepositoryWithTheInputOnStdin(t *testing.T) {
	repo := t.TempDir()
	initialise := exec.CommandContext(t.Context(), "git", "init", "-q")
	initialise.Dir = repo
	if err := initialise.Run(); err != nil {
		t.Fatal(err)
	}
	top, err := gitx.Output(t.Context(), repo, "", "rev-parse", "--show-toplevel")
	if err != nil {
		t.Fatalf("rev-parse in the repository: %v", err)
	}
	resolved, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(top)); got != resolved {
		t.Errorf("top level = %q, want %q", got, resolved)
	}
	output, err := gitx.Output(t.Context(), repo, "faultline\n", "hash-object", "--stdin")
	if err != nil {
		t.Fatalf("hash-object: %v", err)
	}
	if got, want := string(output), "b819bb8821e79a3da54792d7e9ac7c344c8da7ef\n"; got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
}
