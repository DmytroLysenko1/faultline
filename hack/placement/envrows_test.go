package main

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/load"
	"github.com/DmytroLysenko1/faultline/pkg/envaccepted"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	badReads      = "testdata/envrows/bad"
	goodReads     = "testdata/envrows/good"
	listedAccepts = "cmd/listed/testdata/env-accepted"
	emptyModule   = "module example.com/empty\n\ngo 1.27\n"
)

func withAcceptedNames(t *testing.T, content string) string {
	t.Helper()
	root := filetest.Copy(t, goodReads)
	filetest.WriteAt(t, filepath.Join(root, listedAccepts), []byte(content))
	return root
}

func emptyModuleRoot(t *testing.T) string {
	t.Helper()
	return withGoMod(t, emptyModule)
}

func withGoMod(t *testing.T, content string) string {
	t.Helper()
	root := t.TempDir()
	filetest.WriteAt(t, filepath.Join(root, "go.mod"), []byte(content))
	return root
}

func TestEveryEnvNameABinaryReadsHasARowOrAnAcceptedLine(t *testing.T) {
	tests := []struct {
		name    string
		args    string
		want    []string
		wantErr error
	}{
		{
			name: "reads without a row or an accepted line are reported in a binary with rows or an accepted file",
			args: badReads,
			want: []string{
				"env-unlisted cmd/app APP_DEBUG_DUMP at cmd/app/main.go:17",
				"env-unlisted cmd/app APP_TIMEOUT at cmd/app/main.go:19",
				"env-unlisted cmd/listed LISTED_NAME at cmd/listed/main.go:6",
			},
		},
		{
			name: "rows and accepted names cover every read, and a binary with neither waits for its table",
			args: goodReads,
		},
		{
			name:    "a malformed accepted file is an error",
			args:    withAcceptedNames(t, "lower\n"),
			wantErr: envaccepted.ErrGrammar,
		},
		{
			name: "a module without binaries has nothing to check",
			args: emptyModuleRoot(t),
		},
		{
			name: "a loose tree without go.mod cannot resolve rows and is left to the module check",
			args: t.TempDir(),
		},
		{
			name:    "a go.mod without a module line is an error",
			args:    withGoMod(t, "go 1.27\n"),
			wantErr: load.ErrNoModule,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := envRowFindings(t.Context(), tt.args)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTheTreeCheckFailsOnEveryUnlistedEnvRead(t *testing.T) {
	got := runTool(t, treeArguments(badReads))
	unlisted := slices.DeleteFunc(strings.Split(got.Stdout, "\n"), func(line string) bool {
		return !strings.HasPrefix(line, string(kindEnvUnlisted))
	})
	want := []string{
		"env-unlisted cmd/app APP_DEBUG_DUMP" + strings.TrimSuffix(unlistedSuffix(), "\n"),
		"env-unlisted cmd/app APP_TIMEOUT" + strings.TrimSuffix(unlistedSuffix(), "\n"),
		"env-unlisted cmd/listed LISTED_NAME" + strings.TrimSuffix(unlistedSuffix(), "\n"),
	}
	if got.Exit != 1 {
		t.Errorf("exit = %d, want 1", got.Exit)
	}
	if diff := cmp.Diff(want, unlisted); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}

func TestOnlyAFileDirectlyInACmdDirBelongsToABinary(t *testing.T) {
	tests := []struct {
		name string
		args string
		want bool
	}{
		{
			name: "a file in a binary dir belongs to it",
			args: "cmd/app/main.go",
			want: true,
		},
		{
			name: "a file directly in cmd belongs to no binary",
			args: "cmd/main.go",
		},
		{
			name: "a file in a dir below a binary belongs to no binary",
			args: "cmd/app/inner/main.go",
		},
		{
			name: "a file in a top-level dir outside cmd belongs to no binary",
			args: "app/main.go",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scan := envScan{
				binaries: map[string]*binaryTable{},
			}
			_, got := scan.binaryOf(tt.args)
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
