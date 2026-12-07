package routerules

import (
	"errors"
	"io"
	"testing"

	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
)

var errDevice = errors.New("input/output error")

type failingFile struct{}

func (failingFile) Read([]byte) (int, error) {
	return 0, errDevice
}

func (failingFile) Close() error {
	return nil
}

func TestAFileTheSystemFailsToReadIsNoConfigError(t *testing.T) {
	var file io.ReadCloser = failingFile{}

	_, err := readClosing(file, MaxFileBytes)

	if !errors.Is(err, errDevice) {
		t.Fatalf("readClosing = %v, want %v", err, errDevice)
	}
	if errors.Is(err, fielderr.ErrConfig) {
		t.Errorf("readClosing = %v, want no config refusal", err)
	}
}
