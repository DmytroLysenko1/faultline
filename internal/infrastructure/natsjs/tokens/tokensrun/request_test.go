package tokensrun_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/rolestack"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/tokens/tokensrun"
	"github.com/DmytroLysenko1/faultline/pkg/difftest"
)

const usagePrefix = "usage: faultline tokens"

func TestARequestNotParsedIsAUsageErrorBeforeAnyOutputOrDial(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")

	code, err := tokensrun.Run(t.Context(), &tokensrun.Request{
		File: path,
	}, &tokensrun.Config{})

	_, statErr := os.Stat(path)
	difftest.Assert(t, "code, usage error and no token file", []any{rolestack.ExitConfig, true, true}, []any{
		code,
		err != nil && strings.HasPrefix(err.Error(), usagePrefix),
		errors.Is(statErr, fs.ErrNotExist),
	})
}
