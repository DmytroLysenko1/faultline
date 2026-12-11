package tokenscli_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/tokenscli"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/difftest"
)

func TestARequestNotParsedIsAUsageErrorBeforeAnyOutputOrDial(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")

	code, err := tokenscli.Run(t.Context(), &tokenscli.Request{
		File: path,
	}, &tokenscli.Config{})

	_, statErr := os.Stat(path)
	difftest.Assert(t, "code, usage error and no token file", []any{rolestack.ExitConfig, true, true}, []any{
		code,
		err != nil && err.Error() == tokenscli.Usage(),
		errors.Is(statErr, fs.ErrNotExist),
	})
}
