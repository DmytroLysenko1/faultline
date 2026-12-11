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
	"github.com/DmytroLysenko1/faultline/pkg/filerefusal"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const catalogHash = 0xd62d3df8

func relativeLink(t *testing.T, target string) string {
	t.Helper()
	link := filepath.Join(t.TempDir(), "routes.yaml")
	relative, err := filepath.Rel(filepath.Dir(link), target)
	if err != nil {
		t.Fatalf("relative target: %v", err)
	}
	filetest.LinkAt(t, link, relative)
	return link
}

func fifo(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "routes.fifo")
	if err := syscall.Mkfifo(path, uint32(filetest.FileMode)); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	return path
}

func unreadable(t *testing.T) string {
	t.Helper()
	path := routerulestest.Write(t, routerulestest.Catalog)
	filetest.Unreadable(t, path)
	return path
}

func fileLine(path string) string {
	return string(routerules.FieldFile) + ": " + filerefusal.Check(path).Error()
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
			args: filetest.Link(t, routerulestest.Write(t, routerulestest.Catalog)),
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
	tooLong := filetest.TooLongName(t)
	clashing := routerulestest.Write(t, routerulestest.Clashing)
	oversized := routerulestest.Write(t, strings.Repeat("#", routerules.MaxFileBytes+1))
	loop := filetest.Loop(t)
	tests := []struct {
		name    string
		args    string
		want    string
		wantErr error
	}{
		{
			name:    "missing file",
			args:    missing,
			want:    fileLine(missing),
			wantErr: os.ErrNotExist,
		},
		{
			name:    "a directory",
			args:    dir,
			want:    fileLine(dir),
			wantErr: filerefusal.ErrNotRegular,
		},
		{
			name:    "a named pipe does not block startup",
			args:    pipe,
			want:    fileLine(pipe),
			wantErr: filerefusal.ErrNotRegular,
		},
		{
			name:    "a name longer than the system allows",
			args:    tooLong,
			want:    fileLine(tooLong),
			wantErr: syscall.ENAMETOOLONG,
		},
		{
			name:    "a link that points at itself",
			args:    loop,
			want:    fileLine(loop),
			wantErr: syscall.ELOOP,
		},
		{
			name: "a rule that clashes with another names its line",
			args: clashing,
			want: string(routerules.FieldFile) + ": " + clashing + ": line 7: invalid route rules: " +
				`service 0, route 1: duplicates "/products/{sku}/reviews"`,
			wantErr: operation.ErrInvalidRules,
		},
		{
			name: "a file above the size limit",
			args: oversized,
			want: string(routerules.FieldFile) + ": " + oversized + ": invalid route rules: " +
				"file is 1048577 bytes, at most 1048576",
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
			if diff := cmp.Diff(tt.want, err.Error()); diff != "" {
				t.Errorf("refusal (-want +got):\n%s", diff)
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
		string(routerules.FieldFile) + ": open " + locked + ": permission denied",
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("refusal (-want +got):\n%s", diff)
	}
}
