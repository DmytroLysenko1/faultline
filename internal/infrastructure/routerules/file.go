package routerules

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
)

const FieldFile fielderr.Name = "routerules.File"

type openFunc func(path string) (io.ReadCloser, error)

type Loaded struct {
	Rules *operation.Rules
	Hash  uint32
}

func LoadFile(path string) (Loaded, error) {
	return loadFile(path, openRules)
}

func loadFile(path string, open openFunc) (Loaded, error) {
	if path == "" {
		rules, err := operation.NewRules(nil)
		return Loaded{
			Rules: rules,
		}, err
	}
	data, err := readAtMost(path, MaxFileBytes, open)
	if err != nil {
		return Loaded{}, filerefusal.FieldRefusal(FieldFile, err)
	}
	rules, err := Parse(data)
	if err != nil {
		return Loaded{}, unparsable(path, err)
	}
	return Loaded{
		Rules: rules,
		Hash:  crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)),
	}, nil
}

func unparsable(path string, err error) error {
	return &fielderr.Error{
		Field: FieldFile,
		Err:   fmt.Errorf("%s: %w", path, err),
	}
}

func readAtMost(path string, limit int64, open openFunc) ([]byte, error) {
	if err := filerefusal.Check(path); err != nil {
		return nil, err
	}
	file, err := open(path)
	if err != nil {
		return nil, err
	}
	return readClosing(file, limit)
}

func openRules(path string) (io.ReadCloser, error) {
	return os.Open(path) //nolint:gosec // G304: the operator names this file
}

func readClosing(file io.ReadCloser, limit int64) ([]byte, error) {
	data, readErr := io.ReadAll(io.LimitReader(file, limit+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	return data, nil
}
