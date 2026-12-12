package gitxtest

import (
	"testing"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
)

func Init(tb testing.TB) string {
	tb.Helper()
	repo := tb.TempDir()
	if _, err := gitx.Output(tb.Context(), repo, "", "init", "-q", "-b", "main"); err != nil {
		tb.Fatal(err)
	}
	return repo
}
