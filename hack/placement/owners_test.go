package main

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
)

type ownersWant struct {
	Exit   int
	Stdout string
	Stderr string
}

func TestOwnersListsTheMappedOwnerPackagesOfTheChangedFiles(t *testing.T) {
	tests := []struct {
		name    string
		mapText string
		changed string
		want    ownersWant
	}{
		{
			name:    "a row with its layer after another field keeps its package",
			mapText: "internal/domain/a concerns=rule layer=domain\n",
			changed: "internal/domain/a/a.go\n",
			want: ownersWant{
				Stdout: "./internal/domain/a\n",
			},
		},
		{
			name:    "a harness row is not an owner",
			mapText: "test/replay layer=test\ninternal/domain/a layer=domain\n",
			changed: "test/replay/replay_test.go\ninternal/domain/a/a.go\ninternal/domain/a/b.go\n",
			want: ownersWant{
				Stdout: "./internal/domain/a\n",
			},
		},
		{
			name:    "a stale row whose package is not among the changed files is not listed",
			mapText: "internal/domain/gone layer=domain\ninternal/domain/a layer=domain\n",
			changed: "internal/domain/a/a.go\n",
			want: ownersWant{
				Stdout: "./internal/domain/a\n",
			},
		},
		{
			name:    "an owner-layer package without a row fails",
			mapText: "internal/domain/a layer=domain\n",
			changed: "internal/domain/a/a.go\ninternal/domain/new/new.go\n",
			want: ownersWant{
				Exit:   1,
				Stdout: "./internal/domain/a\n",
				Stderr: "missing-row internal/domain/new layer=domain row-in=placement.map\n",
			},
		},
		{
			name:    "a package outside the owner layers without a row is skipped",
			mapText: "internal/domain/a layer=domain\n",
			changed: "tools/x/x.go\ntest/new/new_test.go\n",
			want:    ownersWant{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writeFile(t, filepath.Join(root, corpusMap), tt.mapText)
			changed := filepath.Join(t.TempDir(), "changed")
			writeFile(t, changed, tt.changed)
			var stdout, stderr bytes.Buffer
			exit := run([]string{"-map", corpusMap, "-owners", changed, root}, &stdout, &stderr)
			got := ownersWant{
				Exit:   exit,
				Stdout: stdout.String(),
				Stderr: stderr.String(),
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
