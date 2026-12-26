package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/internal/infrastructure/natsjs/rights"
)

const (
	issuedContent  = "issued before"
	replacement    = "replacement"
	plainFileMode  = 0o644
	unlistableMode = 0o300
	leftoverCreds  = "former-role" + credsExtension
	unrelatedNotes = "notes.txt"
)

func TestTheGeneratorKeepsIssuedAccounts(t *testing.T) {
	tests := []struct {
		name string
		args func(t *testing.T) string
	}{
		{
			name: "a whole issued set",
			args: func(t *testing.T) string {
				t.Helper()
				return generated(t).dir
			},
		},
		{
			name: "only the conf is left",
			args: func(t *testing.T) string {
				t.Helper()
				return directoryWith(t, confFile)
			},
		},
		{
			name: "only the creds of one user are left",
			args: func(t *testing.T) string {
				t.Helper()
				return directoryWith(t, rights.TokensName+credsExtension)
			},
		},
		{
			name: "only the creds of a user no longer issued are left",
			args: func(t *testing.T) string {
				t.Helper()
				return directoryWith(t, leftoverCreds)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := tt.args(t)
			before := contentsOf(t, dir)
			var stdout, stderr bytes.Buffer

			code := run([]string{"-out", dir}, &stdout, &stderr)

			if code != exitFailed || stdout.Len() != 0 {
				t.Errorf("run = %d with stdout %q, want %d and nothing", code, stdout.String(), exitFailed)
			}
			if !strings.Contains(stderr.String(), dir+" "+errIssuedBefore.Error()) {
				t.Errorf("stderr %q, want it to refuse %s because it %q", stderr.String(), dir, errIssuedBefore)
			}
			if diff := cmp.Diff(before, contentsOf(t, dir)); diff != "" {
				t.Errorf("files (-before +after):\n%s", diff)
			}
		})
	}
}

func TestTheGeneratorWritesNothingIntoADirectoryItCannotList(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root lists every directory")
	}
	dir := directoryWith(t, unrelatedNotes)
	if err := os.Chmod(dir, unlistableMode); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	var stdout, stderr bytes.Buffer

	code := run([]string{"-out", dir}, &stdout, &stderr)

	if err := os.Chmod(dir, directoryMode); err != nil {
		t.Fatalf("Chmod back: %v", err)
	}
	if code != exitFailed || stdout.Len() != 0 {
		t.Errorf("run = %d with stdout %q, want %d and nothing", code, stdout.String(), exitFailed)
	}
	want := map[string]string{
		unrelatedNotes: issuedContent,
	}
	if diff := cmp.Diff(want, contentsOf(t, dir)); diff != "" {
		t.Errorf("files (-want +got):\n%s", diff)
	}
}

func TestTheGeneratorIssuesNextToUnrelatedFiles(t *testing.T) {
	dir := directoryWith(t, unrelatedNotes)
	var stdout, stderr bytes.Buffer

	if code := run([]string{"-out", dir}, &stdout, &stderr); code != exitOK {
		t.Fatalf("run = %d, want %d: %s", code, exitOK, stderr.String())
	}

	if diff := cmp.Diff(issuedContent, contentsOf(t, dir)[unrelatedNotes]); diff != "" {
		t.Errorf("the unrelated file (-want +got):\n%s", diff)
	}
}

func TestWriteFileNeverReplacesAFile(t *testing.T) {
	path := filepath.Join(directoryWith(t, confFile), confFile)

	err := writeFile(path, []byte(replacement))

	if !errors.Is(err, fs.ErrExist) {
		t.Errorf("writeFile = %v, want %v", err, fs.ErrExist)
	}
	want := map[string]string{
		confFile: issuedContent,
	}
	if diff := cmp.Diff(want, contentsOf(t, filepath.Dir(path))); diff != "" {
		t.Errorf("files (-want +got):\n%s", diff)
	}
}

func directoryWith(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), outputDir)
	if err := os.Mkdir(dir, directoryMode); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(issuedContent), plainFileMode); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return dir
}

func contentsOf(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	contents := map[string]string{}
	for _, entry := range entries {
		content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		contents[entry.Name()] = string(content)
	}
	return contents
}
