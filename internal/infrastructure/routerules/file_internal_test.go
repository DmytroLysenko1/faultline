package routerules

import (
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

type failingFile struct {
	Path string
}

func (f failingFile) Read([]byte) (int, error) {
	return 0, filetest.SystemFailure(filetest.ReadOp, f.Path)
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
				return nil, filetest.SystemFailure(filetest.OpenOp, path)
			},
			want: string(FieldFile) + ": " + filetest.SystemFailure(filetest.OpenOp, path).Error(),
		},
		{
			name: "the read fails",
			args: func(path string) (io.ReadCloser, error) {
				return failingFile{
					Path: path,
				}, nil
			},
			want: string(FieldFile) + ": read: " + filetest.SystemFailure(filetest.ReadOp, path).Error(),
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
