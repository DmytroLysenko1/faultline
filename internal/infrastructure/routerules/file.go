package routerules

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
)

var ErrNotRegular = errors.New("not a regular file")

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
		return Loaded{}, fmt.Errorf("%s: %w", path, err)
	}
	return Loaded{
		Rules: rules,
		Hash:  crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)),
	}, nil
}

func readAtMost(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w (%s)", ErrNotRegular, info.Mode().Type())
	}
	file, err := os.Open(path) //nolint:gosec // G304: the operator names this file in ROUTE_RULES_FILE
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(file, limit+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	return data, nil
}
