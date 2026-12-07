package routerules

import (
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
)

const (
	openOp = "open"
	readOp = "read"
)

type failingFile struct {
	Path string
}

func (f failingFile) Read([]byte) (int, error) {
	return 0, regularfiletest.SystemFailure(readOp, f.Path)
}

func (failingFile) Close() error {
	return nil
}

func TestAFileTheSystemFailsOnIsNoConfigError(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Catalog)
	tests := []struct {
		name string
		args openFunc
		want string
	}{
		{
			name: "the open fails",
			args: func(path string) (io.ReadCloser, error) {
				return nil, regularfiletest.SystemFailure(openOp, path)
			},
			want: path + ": open " + path + ": input/output error",
		},
		{
			name: "the read fails",
			args: func(path string) (io.ReadCloser, error) {
				return failingFile{
					Path: path,
				}, nil
			},
			want: path + ": read: read " + path + ": input/output error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loaded, err := loadFile(path, tt.args)

			if !errors.Is(err, syscall.EIO) {
				t.Fatalf("loadFile = %v, want %v", err, syscall.EIO)
			}
			got := []any{
				errors.Is(err, fielderr.ErrConfig),
				err.Error(),
				loaded,
			}
			want := []any{
				false,
				tt.want,
				Loaded{},
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("system failure (-want +got):\n%s", diff)
			}
		})
	}
}
