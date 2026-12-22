package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/DmytroLysenko1/faultline/hack/internal/gitx"
	"github.com/DmytroLysenko1/faultline/hack/internal/gitx/gitxtest"
	"github.com/DmytroLysenko1/faultline/hack/internal/tooltest"
	"github.com/DmytroLysenko1/faultline/pkg/testkit/filetest"
)

const (
	sourceA       = "internal/a/a.go"
	sourceOld     = "internal/a/old.go"
	sourceGone    = "internal/gone/x.go"
	docA          = "docs/a.md"
	docB          = "docs/b.md"
	goSource      = "package a\n"
	docAText      = "# internal/a\n\nSee `old.go` and internal/a/a.go.\n"
	docBText      = "# untouched\n\nmentions internal/gone/x.go from long ago\n"
	directoryMode = 0o755
	baseRef       = "HEAD~1"
	docLinks      = "docs/links.md"
	neverReported = "docs/links.md:1 names missing internal/a/never.go\n"
)

type files map[string]string

type change struct {
	write  files
	remove []string
}

type want = tooltest.Want

func gitIn(t *testing.T, repo string, arguments ...string) {
	t.Helper()
	if _, err := gitx.Output(t.Context(), repo, "", arguments...); err != nil {
		t.Fatalf("%v", err)
	}
}

func writeFiles(t *testing.T, repo string, contents files) {
	t.Helper()
	for name, content := range contents {
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), directoryMode); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		filetest.WriteAt(t, path, []byte(content))
	}
}

func commitAll(t *testing.T, repo, message string) {
	t.Helper()
	gitIn(t, repo, "add", "-A")
	gitIn(t, repo, "-c", "user.name=c", "-c", "user.email=c@c", "commit", "-qm", message)
}

func repositoryWith(t *testing.T, head change) string {
	t.Helper()
	repo := gitxtest.Init(t)
	writeFiles(t, repo, files{
		sourceA:   goSource,
		sourceOld: goSource,
		docA:      docAText,
		docB:      docBText,
	})
	commitAll(t, repo, "base")
	writeFiles(t, repo, head.write)
	for _, name := range head.remove {
		if err := os.Remove(filepath.Join(repo, name)); err != nil {
			t.Fatalf("remove %s: %v", name, err)
		}
	}
	commitAll(t, repo, "head")
	return repo
}

func TestDocsNamingGoneOrMissingPathsDrift(t *testing.T) {
	tests := []struct {
		name string
		args change
		want want
	}{
		{
			name: "a doc updated with the deletion does not drift",
			args: change{
				write: files{
					docA: "# internal/a\n\nSee `a.go` and internal/a/a.go.\n",
				},
				remove: []string{sourceOld},
			},
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a doc naming a deleted file drifts",
			args: change{
				remove: []string{sourceOld},
			},
			want: want{
				Exit:   1,
				Stdout: "docs/a.md:3 names internal/a/old.go, deleted\n",
			},
		},
		{
			name: "a doc naming a renamed file drifts",
			args: change{
				write: files{
					"internal/a/new.go": goSource,
				},
				remove: []string{sourceOld},
			},
			want: want{
				Exit:   1,
				Stdout: "docs/a.md:3 names internal/a/old.go, renamed to internal/a/new.go\n",
			},
		},
		{
			name: "a doc naming a gone directory drifts",
			args: change{
				write: files{
					"internal/b/a.go":   goSource,
					"internal/b/old.go": goSource,
					docA:                "# internal/b\n\nSee internal/a.\n",
				},
				remove: []string{sourceA, sourceOld},
			},
			want: want{
				Exit:   1,
				Stdout: "docs/a.md:3 names internal/a, directory gone\n",
			},
		},
		{
			name: "a touched doc naming a path that never existed drifts",
			args: change{
				write: files{
					docB: docBText + "and internal/a/never.go\n",
				},
			},
			want: want{
				Exit:   1,
				Stdout: "docs/b.md:3 names missing internal/gone/x.go\ndocs/b.md:4 names missing internal/a/never.go\n",
			},
		},
		{
			name: "an untouched doc naming an old missing path does not drift",
			args: change{
				write: files{
					sourceA: goSource + "\nvar x = 1\n",
				},
			},
			want: want{
				Exit: 0,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := repositoryWith(t, tt.args)
			got := tooltest.Exited(tooltest.InContext(t, run), "-repo", repo, "-base", baseRef, "-head", "HEAD")
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestURLsAreNotRepositoryPaths(t *testing.T) {
	tests := []struct {
		name string
		args string
		want want
	}{
		{
			name: "a link target with a scheme is not a path",
			args: "[tracker](https://tracker.debian.org/pkg/src:golang-github-cilium-ebpf) and internal/a/never.go\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a code span with a host is not a path",
			args: "`golang.org/x/perf/cmd/benchstat` and `internal/a/never.go`\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a host with a port is not a path",
			args: "see example.org:8443/pkg/x and internal/a/never.go\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a host ending in go is not a bare file",
			args: "# internal/a\n\nSee `pkg.go.dev/net/http` and `old.go`.\n",
			want: want{
				Exit: 0,
			},
		},
		{
			name: "a link target after a URL text is a path",
			args: "[https://example.org/docs/x](internal/a/never.go)\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a path after a URL link is a path",
			args: "[x](https://example.org/pkg/x),internal/a/never.go\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a code span after a URL code span is a path",
			args: "`https://example.org/pkg/x`,`internal/a/never.go`\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a path after an autolink is a path",
			args: "<https://example.org/pkg/x>,internal/a/never.go\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a table cell after a URL cell is a path",
			args: "|https://example.org/pkg/x|internal/a/never.go|\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
		{
			name: "a dotted directory inside a path is not a host",
			args: "see internal/site.old/pkg/never.go\n",
			want: want{
				Exit:   1,
				Stdout: "docs/links.md:1 names missing internal/site.old/pkg/never.go\n",
			},
		},
		{
			name: "a path from the current directory is not a host",
			args: "go run ./internal/a/never.go\n",
			want: want{
				Exit:   1,
				Stdout: neverReported,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := repositoryWith(t, change{
				write: files{
					docLinks: tt.args,
				},
			})
			got := tooltest.Exited(tooltest.InContext(t, run), "-repo", repo, "-base", baseRef, "-head", "HEAD")
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUsageErrorsExitTwo(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want want
	}{
		{
			name: "no arguments",
			args: nil,
			want: want{
				Exit: 2,
			},
		},
		{
			name: "an unknown flag",
			args: []string{"-nope"},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a positional argument",
			args: []string{"-repo", ".", "-base", "x", "extra"},
			want: want{
				Exit: 2,
			},
		},
		{
			name: "a directory that is not a repository",
			args: []string{"-repo", t.TempDir(), "-base", "x"},
			want: want{
				Exit: 2,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, tooltest.Exited(tooltest.InContext(t, run), tt.args...)); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAnUnknownHeadIsAUsageError(t *testing.T) {
	repo := repositoryWith(t, change{
		remove: []string{sourceOld},
	})
	if diff := cmp.Diff(want{
		Exit: 2,
	}, tooltest.Exited(tooltest.InContext(t, run), "-repo", repo, "-base", baseRef, "-head", "nope")); diff != "" {
		t.Errorf("mismatch (-want +got):\n%s", diff)
	}
}
