package gitx_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/gitx/gitxtest"
)

func TestOutputRunsGitInTheRepositoryWithTheInputOnStdin(t *testing.T) {
	repo := gitxtest.Init(t)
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
}
