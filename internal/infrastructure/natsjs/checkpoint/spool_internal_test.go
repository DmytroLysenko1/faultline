package checkpoint

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/application/processing"
)

func TestASpoolFileFailureNamesTheSpoolOnce(t *testing.T) {
	tests := []struct {
		name string
		args func(writer processing.CheckpointWriter) error
	}{
		{
			name: "write",
			args: func(writer processing.CheckpointWriter) error {
				_, err := writer.Write(make([]byte, spoolBuffer+1))
				return err
			},
		},
		{
			name: "close",
			args: func(writer processing.CheckpointWriter) error {
				return writer.Close()
			},
		},
		{
			name: "close with bytes still buffered",
			args: func(writer processing.CheckpointWriter) error {
				_, err := writer.Write(make([]byte, 1))
				return errors.Join(err, writer.Close())
			},
		},
		{
			name: "abort",
			args: func(writer processing.CheckpointWriter) error {
				return writer.Abort()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := startWorld(t)
			sink, _ := w.started(t)
			writer, err := sink.Begin(t.Context(), spoolAt(firstPosition))
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			broken := writer.(*spoolWriter)
			if err := broken.file.Close(); err != nil {
				t.Fatalf("close the spool file: %v", err)
			}

			err = tt.args(writer)

			if err == nil || strings.Count(err.Error(), broken.spool.name) != 1 {
				t.Errorf("error = %v, want one mention of %s", err, broken.spool.name)
			}
			if !errors.Is(err, os.ErrClosed) || !errors.Is(err, processing.ErrCheckpointUnavailable) {
				t.Errorf("error = %v, want os.ErrClosed under ErrCheckpointUnavailable", err)
			}
		})
	}
}
