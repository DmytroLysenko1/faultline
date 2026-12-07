package routerules

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
)

type Loaded struct {
	Rules *operation.Rules
	Hash  uint32
}

func LoadFile(path string) (Loaded, error) {
	if path == "" {
		rules, err := operation.NewRules(nil)
		return Loaded{
			Rules: rules,
		}, err
	}
	data, err := readAtMost(path, MaxFileBytes)
	if err != nil {
		return Loaded{}, fmt.Errorf("%s: %w", path, err)
	}
	rules, err := Parse(data)
	if err != nil {
		return Loaded{}, refused(path, err)
	}
	return Loaded{
		Rules: rules,
		Hash:  crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)),
	}, nil
}

func refused(path string, err error) error {
	return fielderr.Refused(fmt.Errorf("%s: %w", path, err))
}

func readAtMost(path string, limit int64) ([]byte, error) {
	if err := regularfile.Check(path); err != nil {
		return nil, err
	}
	file, err := os.Open(path) //nolint:gosec // G304: the operator names this file
	if err != nil {
		return nil, regularfile.OperatorRefusal(err)
	}
	return readClosing(file, limit)
}

func readClosing(file io.ReadCloser, limit int64) ([]byte, error) {
	data, readErr := io.ReadAll(io.LimitReader(file, limit+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	return data, nil
}
