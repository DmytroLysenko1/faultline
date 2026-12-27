package reference

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"go.opentelemetry.io/collector/pdata/ptrace"
)

const RecordingPath = "test/demo/otel-demo/traces.otlp.json.gz"

func Recording(path string) (exports []ptrace.Traces, err error) {
	file, err := os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, file.Close())
	}()
	unzipped, err := gzip.NewReader(file)
	if err != nil {
		return nil, fmt.Errorf("unzip %s: %w", path, err)
	}
	return decodeExports(json.NewDecoder(unzipped))
}

func decodeExports(recorded *json.Decoder) ([]ptrace.Traces, error) {
	var exports []ptrace.Traces
	for {
		export, err := nextExport(recorded)
		if errors.Is(err, io.EOF) {
			return exports, nil
		}
		if err != nil {
			return nil, fmt.Errorf("export %d: %w", len(exports)+1, err)
		}
		exports = append(exports, export)
	}
}

func nextExport(recorded *json.Decoder) (ptrace.Traces, error) {
	var export json.RawMessage
	if err := recorded.Decode(&export); err != nil {
		return ptrace.Traces{}, err
	}
	var decoder ptrace.JSONUnmarshaler
	return decoder.UnmarshalTraces(export)
}
