package routerules_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/operation"
	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/resource"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules"
	"github.com/DmytroLysenko1/faultline/internal/infrastructure/routerules/routerulestest"
	"github.com/DmytroLysenko1/faultline/pkg/fielderr"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile"
	"github.com/DmytroLysenko1/faultline/pkg/regularfile/regularfiletest"
)

const (
	catalogHash = 0xd62d3df8
	nameMax     = 255
)

func relativeLink(t *testing.T, target string) string {
	t.Helper()
	link := filepath.Join(t.TempDir(), "routes.yaml")
	relative, err := filepath.Rel(filepath.Dir(link), target)
	if err != nil {
		t.Fatalf("relative target: %v", err)
	}
	regularfiletest.LinkAt(t, link, relative)
	return link
}

func fifo(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "routes.fifo")
	if err := syscall.Mkfifo(path, uint32(regularfiletest.FileMode)); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	return path
}

func unreadable(t *testing.T) string {
	t.Helper()
	path := routerulestest.Write(t, routerulestest.Catalog)
	regularfiletest.Unreadable(t, path)
	return path
}

func normalizedReview(rules *operation.Rules) operation.Operation {
	catalog := resource.ServiceRef{
		Namespace: "shop",
		Name:      "catalog",
	}
	return operation.NewNormalizer(rules).Normalize(catalog, &operation.Facts{
		HTTPMethod: "GET",
		Path:       "/products/ABC123/reviews",
	})
}

func TestTheRouteRulesFileReachesTheNormalizer(t *testing.T) {
	type want struct {
		Operation string
		Hash      uint32
	}
	tests := []struct {
		name string
		args string
		want want
	}{
		{
			name: "no file",
			args: "",
			want: want{
				Operation: "GET /products/ABC123/reviews",
			},
		},
		{
			name: "a file with the catalog routes",
			args: routerulestest.Write(t, routerulestest.Catalog),
			want: want{
				Operation: "GET /products/{sku}/reviews",
				Hash:      catalogHash,
			},
		},
		{
			name: "an absolute symlink to a file in another directory",
			args: regularfiletest.Link(t, routerulestest.Write(t, routerulestest.Catalog)),
			want: want{
				Operation: "GET /products/{sku}/reviews",
				Hash:      catalogHash,
			},
		},
		{
			name: "a relative symlink that leaves its directory",
			args: relativeLink(t, routerulestest.Write(t, routerulestest.Catalog)),
			want: want{
				Operation: "GET /products/{sku}/reviews",
				Hash:      catalogHash,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loaded, err := routerules.LoadFile(tt.args)
			if err != nil {
				t.Fatalf("LoadFile: %v", err)
			}
			got := want{
				Operation: normalizedReview(loaded.Rules).Name,
				Hash:      loaded.Hash,
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("loaded rules (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLoadingTheSameFileTwiceGivesTheSameHash(t *testing.T) {
	path := routerulestest.Write(t, routerulestest.Catalog)
	first, err := routerules.LoadFile(path)
	if err != nil {
		t.Fatalf("first LoadFile: %v", err)
	}
	second, err := routerules.LoadFile(path)
	if err != nil {
		t.Fatalf("second LoadFile: %v", err)
	}
	other, err := routerules.LoadFile(routerulestest.Write(t, routerulestest.Catalog+"# changed\n"))
	if err != nil {
		t.Fatalf("other LoadFile: %v", err)
	}
	got := []bool{first.Hash == second.Hash, first.Hash == other.Hash}
	if diff := cmp.Diff([]bool{true, false}, got); diff != "" {
		t.Errorf("same file, same hash; changed bytes, new hash (-want +got):\n%s", diff)
	}
}

func TestABrokenRouteRulesFileIsAConfigError(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.yaml")
	dir := t.TempDir()
	pipe := fifo(t)
	tooLong := filepath.Join(t.TempDir(), strings.Repeat("r", nameMax+1))
	tests := []struct {
		name    string
		args    string
		want    string
		wantErr error
	}{
		{
			name:    "missing file",
			args:    missing,
			want:    missing + ": stat " + missing + ": no such file",
			wantErr: os.ErrNotExist,
		},
		{
			name:    "a directory",
			args:    dir,
			want:    dir + ": stat " + dir + ": not a regular file (d",
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a named pipe does not block startup",
			args:    pipe,
			want:    pipe + ": stat " + pipe + ": not a regular file (p",
			wantErr: regularfile.ErrNotRegular,
		},
		{
			name:    "a name longer than the system allows",
			args:    tooLong,
			want:    tooLong + ": stat " + tooLong + ": file name too long",
			wantErr: syscall.ENAMETOOLONG,
		},
		{
			name:    "a rule that clashes with another names its line",
			args:    routerulestest.Write(t, routerulestest.Clashing),
			want:    "line 7:",
			wantErr: operation.ErrInvalidRules,
		},
		{
			name:    "a file above the size limit",
			args:    routerulestest.Write(t, strings.Repeat("#", routerules.MaxFileBytes+1)),
			want:    "at most 1048576",
			wantErr: operation.ErrInvalidRules,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loaded, err := routerules.LoadFile(tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("LoadFile = %v, want %v", err, tt.wantErr)
			}
			if !errors.Is(err, fielderr.ErrConfig) {
				t.Errorf("LoadFile = %v, want a config refusal", err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not say %q", err, tt.want)
			}
			if loaded != (routerules.Loaded{}) {
				t.Errorf("LoadFile = %+v with an error, want nothing loaded", loaded)
			}
		})
	}
}

func TestARouteRulesFileTheProcessCannotOpenIsAConfigError(t *testing.T) {
	locked := unreadable(t)

	_, err := routerules.LoadFile(locked)

	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("LoadFile = %v, want %v", err, os.ErrPermission)
	}
	got := []any{
		errors.Is(err, fielderr.ErrConfig),
		err.Error(),
	}
	want := []any{
		true,
		locked + ": open " + locked + ": permission denied",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("refusal (-want +got):\n%s", diff)
	}
}
